#!/usr/bin/env python3
"""SMT loopback scratch-lab kit: development only.

This script stands up, provisions and describes a set of local database
servers that satisfy SMT's experimental AI-migration scratch rules, so that
hybrid and AI generation can be qualified on a developer machine.

It owns:

* TLS material: a private CA and one leaf certificate per server, with the
  SPKI SHA-256 pins SMT checks.
* Generated passwords, one file per principal, mode 0600.
* Six containers (``compose.yaml``): a metadata server and a scratch lab
  server per engine, every port bound to 127.0.0.1.
* Source fixtures on the metadata servers: SMT's CRM fixture on all three
  engines, plus Pagila (PostgreSQL), Sakila (MySQL) and Northwind (SQL
  Server), fetched from pinned sources.
* Scratch slots on the lab servers (``srcslot`` and ``tgtslot``), with the
  administrator schema, marker, builder and writer principals, and on MySQL
  the definer identity view, exactly as docs/live-acceptance.md describes.
* One lab-trust file and one migration config per run, under
  ``$SMTLAB_HOME/runs``.

It must never touch a server it did not create: every connection is a
``docker compose exec`` into this project's containers. Never point it at a
real server, never expose its ports beyond loopback, and keep
``$SMTLAB_HOME`` (default ``~/.smt-lab``) private.

Usage::

    labs/loopback/smtlab.py up          # TLS, passwords, containers
    labs/loopback/smtlab.py provision   # fixtures, readers, slots, manifest
    labs/loopback/smtlab.py trust       # lab-trust + config per run
    labs/loopback/smtlab.py sweep       # smt create --generation hybrid per run
    labs/loopback/smtlab.py reduce      # reduced fixture copies (smtlab_reduce.py)
    labs/loopback/smtlab.py status
    labs/loopback/smtlab.py down        # remove containers and volumes
"""

from __future__ import annotations

import argparse
import base64
import dataclasses
import hashlib
import io
import json
import logging
import os
import re
import secrets
import shutil
import socket
import subprocess
import sys
import tarfile
import tempfile
import time
from pathlib import Path

LOG = logging.getLogger("smtlab")

KIT = Path(__file__).resolve().parent
REPO = KIT.parent.parent
COMPOSE = KIT / "compose.yaml"
HOME = Path(os.environ.get("SMTLAB_HOME", "~/.smt-lab")).expanduser().resolve()

# Scratch slot names follow SMT's slotName rule: lowercase letters and
# digits only, no underscore. MySQL uses the slot as both database and
# namespace, so the same name works on every engine.
SLOTS = ("srcslot", "tgtslot")

# The metadata principal on every metadata server. It reads catalogs only.
READER = "smtreader"

# Logical target schema per engine, used in the migration config's target
# descriptor. SMT rehearses in the leased slot namespace, not here.
TARGET_SCHEMA = {"postgres": "public", "mssql": "dbo", "mysql": "app"}


@dataclasses.dataclass(frozen=True)
class Server:
    """One container in compose.yaml."""

    name: str
    engine: str
    role: str  # "meta" or "lab"
    port: int

    @property
    def dns(self) -> str:
        """The TLS server name SMT verifies (it never resolves it)."""
        return f"{self.name}.smtlab.test"

    @property
    def address(self) -> str:
        return f"127.0.0.1:{self.port}"


SERVERS = {
    s.name: s
    for s in (
        Server("pg-meta", "postgres", "meta", 55432),
        Server("pg-lab", "postgres", "lab", 55433),
        Server("mysql-meta", "mysql", "meta", 53306),
        Server("mysql-lab", "mysql", "lab", 53307),
        Server("mssql-meta", "mssql", "meta", 51433),
        Server("mssql-lab", "mssql", "lab", 51434),
    )
}


def server_for(engine: str, role: str) -> Server:
    """Return the meta or lab server of an engine."""
    return next(s for s in SERVERS.values() if s.engine == engine and s.role == role)


@dataclasses.dataclass(frozen=True)
class Fixture:
    """A source schema on a metadata server.

    ``database`` and ``namespace`` are what SMT's source config names. A
    fixture with a ``url`` is fetched and checked against ``sha256``; an
    empty ``sha256`` is trust-on-first-use: the kit logs the digest it saw
    so it can be pinned.
    """

    name: str
    engine: str
    database: str
    namespace: str
    path: str = ""  # repository-relative file
    url: str = ""
    sha256: str = ""
    member: str = ""  # file inside a downloaded tarball
    license: str = ""


FIXTURES = (
    Fixture("crm", "postgres", "crm", "public", path="testdata/crm/crm_postgres.sql"),
    Fixture("crm", "mysql", "crm", "crm", path="testdata/crm/crm_mysql.sql"),
    Fixture("crm", "mssql", "crm", "dbo", path="testdata/crm/crm_mssql.sql"),
    Fixture(
        "pagila", "postgres", "pagila", "public",
        # The last schema before Pagila moved to PostgreSQL 18 (uuidv7,
        # virtual generated columns) and pgvector in July 2026.
        url="https://raw.githubusercontent.com/devrimgunduz/pagila/"
        "23f7fe7a1e9f5772f85fc14f530583ffa258c6d2/pagila-schema.sql",
        sha256="18de72ae8669a0099b47be6d54b60ca5334114f38db65bf21ae82b0fc752d1ad",
        license="PostgreSQL License",
    ),
    Fixture(
        "sakila", "mysql", "sakila", "sakila",
        url="https://downloads.mysql.com/docs/sakila-db.tar.gz",
        member="sakila-db/sakila-schema.sql",
        sha256="7e4ca26ed9ee0986e01a529a6010ac302db82d4dab12adf8d9e8a267ca1f67cd",
        license="BSD (Oracle)",
    ),
    Fixture(
        "northwind", "mssql", "Northwind", "dbo",
        url="https://raw.githubusercontent.com/microsoft/sql-server-samples/"
        "f0c567a6bd948c94685f3b7fbe6fedbebfe1c883/samples/databases/northwind-pubs/instnwnd.sql",
        sha256="3cc62b3fca6d244a47dbde698b809331e4f85988a0685b2b370717d431e94871",
        license="MIT (Microsoft)",
    ),
)


# --------------------------------------------------------------------------
# Private state under $SMTLAB_HOME
# --------------------------------------------------------------------------


def private_dir(path: Path) -> Path:
    """Create a directory readable only by the current user."""
    path.mkdir(parents=True, exist_ok=True)
    path.chmod(0o700)
    return path


def write_private(path: Path, data: str | bytes) -> None:
    """Write a file with mode 0600, creating it that way from the start."""
    private_dir(path.parent)
    raw = data.encode() if isinstance(data, str) else data
    fd = os.open(path, os.O_WRONLY | os.O_CREAT | os.O_TRUNC, 0o600)
    with os.fdopen(fd, "wb") as handle:
        handle.write(raw)


def password(key: str) -> Path:
    """Return the file holding a generated password, creating it once.

    Passwords are letters and digits only, so they never need quoting in a
    DSN, and they meet SQL Server's complexity rule (upper, lower, digit).
    """
    path = HOME / "secrets" / key
    if not path.exists():
        write_private(path, "Sl" + secrets.token_hex(20) + "Z9")
        LOG.debug("generated password %s", key)
    return path


def read_password(key: str) -> str:
    return password(key).read_text().strip()


def compose_env() -> Path:
    """Write the env file compose.yaml interpolates (admin passwords)."""
    path = HOME / "compose.env"
    lines = [
        f"SMTLAB_HOME={HOME}",
        f"SMTLAB_PG_ADMIN_PASSWORD={read_password('admin-postgres')}",
        f"SMTLAB_MYSQL_ADMIN_PASSWORD={read_password('admin-mysql')}",
        f"SMTLAB_MSSQL_ADMIN_PASSWORD={read_password('admin-mssql')}",
    ]
    write_private(path, "\n".join(lines) + "\n")
    return path


# --------------------------------------------------------------------------
# TLS
# --------------------------------------------------------------------------


def openssl(*args: str, cwd: Path) -> None:
    """Run openssl quietly; raise with its stderr on failure."""
    result = subprocess.run(["openssl", *args], cwd=cwd, capture_output=True, text=True)
    if result.returncode != 0:
        raise RuntimeError(f"openssl {args[0]} failed: {result.stderr.strip()}")


def ensure_tls() -> None:
    """Create the lab CA and a leaf certificate per server, once.

    Leaves carry the server's lab DNS name and 127.0.0.1 as SANs and the
    serverAuth usage SQL Server and Go both require.
    """
    tls = private_dir(HOME / "tls")
    if not (tls / "ca.crt").exists():
        LOG.info("creating the lab certificate authority")
        (tls / "ca.cnf").write_text(
            "[req]\ndistinguished_name=dn\n[dn]\n[v3_ca]\n"
            "basicConstraints=critical,CA:TRUE\nkeyUsage=critical,keyCertSign,cRLSign\n"
            "subjectKeyIdentifier=hash\n"
        )
        openssl("genrsa", "-out", "ca.key", "2048", cwd=tls)
        os.chmod(tls / "ca.key", 0o600)
        openssl("req", "-x509", "-new", "-key", "ca.key", "-sha256", "-days", "825",
                "-subj", "/CN=SMT loopback lab CA", "-config", "ca.cnf",
                "-extensions", "v3_ca", "-out", "ca.crt", cwd=tls)
    for server in SERVERS.values():
        leaf = private_dir(tls / server.name)
        if (leaf / "server.crt").exists():
            continue
        LOG.info("creating the certificate for %s", server.name)
        (leaf / "leaf.ext").write_text(
            "basicConstraints=CA:FALSE\nkeyUsage=critical,digitalSignature,keyEncipherment\n"
            f"extendedKeyUsage=serverAuth\nsubjectAltName=DNS:{server.dns},IP:127.0.0.1\n"
        )
        openssl("genrsa", "-out", "server.key", "2048", cwd=leaf)
        os.chmod(leaf / "server.key", 0o600)
        openssl("req", "-new", "-key", "server.key", "-subj", f"/CN={server.dns}",
                "-out", "server.csr", cwd=leaf)
        openssl("x509", "-req", "-in", "server.csr", "-CA", "../ca.crt", "-CAkey", "../ca.key",
                "-CAcreateserial", "-days", "825", "-sha256", "-extfile", "leaf.ext",
                "-out", "server.crt", cwd=leaf)
        shutil.copyfile(tls / "ca.crt", leaf / "ca.crt")


def spki_pin(server: Server) -> str:
    """Return the hex SHA-256 of the leaf's SubjectPublicKeyInfo (DER)."""
    pem = subprocess.run(
        ["openssl", "x509", "-in", str(HOME / "tls" / server.name / "server.crt"), "-noout", "-pubkey"],
        capture_output=True, text=True, check=True,
    ).stdout
    body = "".join(line for line in pem.splitlines() if line and not line.startswith("-----"))
    return hashlib.sha256(base64.b64decode(body)).hexdigest()


def route(server: Server) -> dict:
    """The VerifiedRoute SMT pins for a server."""
    root = (HOME / "tls" / "ca.crt").read_bytes()
    return {
        "Address": server.address,
        "ServerName": server.dns,
        "SPKISHA256": spki_pin(server),
        "RootPEM": base64.b64encode(root).decode(),
    }


# --------------------------------------------------------------------------
# Containers and admin SQL
# --------------------------------------------------------------------------


def compose(*args: str, stdin: str | None = None, check: bool = True) -> subprocess.CompletedProcess:
    """Run a docker compose command against this kit's project."""
    command = ["docker", "compose", "-f", str(COMPOSE), "--env-file", str(HOME / "compose.env"), *args]
    LOG.debug("docker compose %s", " ".join(args[:3]))
    return subprocess.run(command, input=stdin, capture_output=True, text=True, check=check)


def admin_sql(server: Server, sql: str, database: str | None = None) -> list[list[str]]:
    """Run SQL as the container's administrator and return tab-split rows.

    SQL goes in on stdin, so passwords inside it never appear in a process
    list on the host. The admin password itself is read from the
    container's own environment.
    """
    if server.engine == "postgres":
        argv = ["psql", "-X", "-q", "-v", "ON_ERROR_STOP=1", "-At", "-F", "\t", "-U", "postgres",
                "-d", database or "postgres"]
    elif server.engine == "mysql":
        argv = ["sh", "-c", 'MYSQL_PWD="$MYSQL_ROOT_PASSWORD" exec mysql -uroot -N -B ' + (database or "")]
    else:
        argv = ["bash", "-c", 'SQLCMDPASSWORD="$MSSQL_SA_PASSWORD" exec /opt/mssql-tools18/bin/sqlcmd -S localhost -U sa '
                f'-C -b -h -1 -W -s "$(printf "\\t")" -d "{database or "master"}" -i /dev/stdin']
        sql = "SET NOCOUNT ON;\n" + sql
    result = compose("exec", "-T", server.name, *argv, stdin=sql, check=False)
    if result.returncode != 0:
        raise RuntimeError(f"{server.name}: admin SQL failed: {(result.stderr or result.stdout).strip()[:2000]}")
    return [line.split("\t") for line in result.stdout.splitlines() if line.strip()]


def wait_ready(timeout: float = 300) -> None:
    """Poll every server until it answers a trivial query."""
    deadline = time.monotonic() + timeout
    pending = dict(SERVERS)
    while pending:
        for name, server in list(pending.items()):
            try:
                admin_sql(server, "SELECT 1;")
                LOG.info("%s is ready", name)
                del pending[name]
            except RuntimeError:
                pass
        if pending:
            if time.monotonic() > deadline:
                raise RuntimeError(f"servers not ready: {', '.join(pending)}")
            time.sleep(3)


# --------------------------------------------------------------------------
# Fixtures
# --------------------------------------------------------------------------


def fixture_sql(fixture: Fixture) -> str:
    """Return a fixture's SQL text, fetched and verified when remote."""
    if fixture.path:
        return (REPO / fixture.path).read_text()
    cache = private_dir(HOME / "fixtures") / f"{fixture.name}{Path(fixture.url).suffix or '.sql'}"
    if not cache.exists():
        # curl rather than urllib: downloads.mysql.com refuses Python's
        # client but serves curl, which is present on macOS and Linux.
        LOG.info("fetching %s (%s)", fixture.name, fixture.license)
        fetched = subprocess.run(["curl", "-fsSL", "--max-time", "120", fixture.url],
                                 capture_output=True, check=False)
        if fetched.returncode != 0:
            raise RuntimeError(f"{fixture.name}: download failed: {fetched.stderr.decode().strip()}")
        write_private(cache, fetched.stdout)
    data = cache.read_bytes()
    digest = hashlib.sha256(data).hexdigest()
    if fixture.sha256 and digest != fixture.sha256:
        raise RuntimeError(f"{fixture.name}: checksum {digest} does not match the pinned {fixture.sha256}")
    if not fixture.sha256:
        LOG.warning("%s is not pinned; it hashed to %s", fixture.name, digest)
    if fixture.member:
        with tarfile.open(fileobj=io.BytesIO(data)) as archive:
            member = archive.extractfile(fixture.member)
            if member is None:
                raise RuntimeError(f"{fixture.name}: {fixture.member} missing from the archive")
            return member.read().decode()
    return data.decode("utf-8-sig")


def load_fixture(fixture: Fixture) -> None:
    """Create a fixture's database on its metadata server and load it.

    Sakila creates its own database; the others are loaded into a fresh
    database of the fixture's name.
    """
    server = server_for(fixture.engine, "meta")
    sql = fixture_sql(fixture)
    LOG.info("loading %s into %s", fixture.name, server.name)
    if fixture.engine == "postgres":
        admin_sql(server, f'CREATE DATABASE "{fixture.database}";')
        admin_sql(server, sql, fixture.database)
    elif fixture.engine == "mysql":
        if fixture.name != "sakila":
            admin_sql(server, f"CREATE DATABASE `{fixture.database}`;")
            admin_sql(server, sql, fixture.database)
        else:
            admin_sql(server, sql)
    else:
        admin_sql(server, f"CREATE DATABASE [{fixture.database}];")
        admin_sql(server, sql, fixture.database)


# --------------------------------------------------------------------------
# Metadata readers
# --------------------------------------------------------------------------


def provision_reader(engine: str) -> None:
    """Create the read-only metadata principal on an engine's meta server."""
    server = server_for(engine, "meta")
    secret = read_password(f"{server.name}-{READER}")
    fixtures = [f for f in FIXTURES if f.engine == engine]
    LOG.info("provisioning metadata reader on %s", server.name)
    if engine == "postgres":
        admin_sql(server, f"CREATE ROLE {READER} LOGIN PASSWORD '{secret}' NOSUPERUSER NOCREATEDB "
                          "NOCREATEROLE NOREPLICATION NOBYPASSRLS;")
        for f in fixtures:
            admin_sql(server, f'GRANT CONNECT ON DATABASE "{f.database}" TO {READER};')
            admin_sql(server, f'GRANT USAGE ON SCHEMA "{f.namespace}" TO {READER};\n'
                              f'GRANT SELECT ON ALL TABLES IN SCHEMA "{f.namespace}" TO {READER};', f.database)
    elif engine == "mysql":
        statements = [f"CREATE USER '{READER}'@'%' IDENTIFIED BY '{secret}';"]
        statements += [f"GRANT SELECT, SHOW VIEW ON `{f.database}`.* TO '{READER}'@'%';" for f in fixtures]
        admin_sql(server, "\n".join(statements))
    else:
        admin_sql(server, f"CREATE LOGIN [{READER}] WITH PASSWORD = '{secret}', CHECK_POLICY = OFF;")
        for f in fixtures:
            admin_sql(server, f"CREATE USER [{READER}] FOR LOGIN [{READER}];\n"
                              f"GRANT SELECT, VIEW DEFINITION ON SCHEMA::[{f.namespace}] TO [{READER}];",
                      f.database)


def metadata_identity(fixture: Fixture) -> dict:
    """Read the server, database and namespace identity SMT pins for a source."""
    server = server_for(fixture.engine, "meta")
    if fixture.engine == "postgres":
        row = admin_sql(server, (
            "SELECT (pg_catalog.pg_control_system()).system_identifier::text,"
            " (SELECT oid::text FROM pg_catalog.pg_database WHERE datname=current_database()),"
            " current_setting('server_version'),"
            f" (SELECT oid::text FROM pg_catalog.pg_namespace WHERE nspname='{fixture.namespace}');"),
            fixture.database)[0]
        server_id, database_id, version, namespace_id = row
        principal = user = READER
    elif fixture.engine == "mysql":
        server_id, version = admin_sql(server, "SELECT @@server_uuid, @@version;")[0]
        database_id = namespace_id = fixture.database
        principal, user = f"{READER}@%", READER
    else:
        row = admin_sql(server, (
            "SELECT CONVERT(nvarchar(128),SERVERPROPERTY('ServerName')), CONVERT(varchar(24),DB_ID()),"
            " CONVERT(nvarchar(128),SERVERPROPERTY('ProductVersion')),"
            f" CONVERT(varchar(24),SCHEMA_ID('{fixture.namespace}'));"), fixture.database)[0]
        server_id, database_id, version, namespace_id = row
        principal = user = READER
    return {
        "Resource": {"Engine": fixture.engine, "Server": server_id, "DatabaseID": database_id,
                     "Database": fixture.database},
        "Route": route(server),
        "Namespace": fixture.namespace,
        "NamespaceID": namespace_id,
        "Principal": principal,
        "User": user,
        "Version": version,
    }


# --------------------------------------------------------------------------
# Scratch slots
# --------------------------------------------------------------------------


def principals(slot: str) -> tuple[str, str]:
    """Builder and writer names for a slot (distinct per slot on a server)."""
    prefix = slot[:3]
    return f"{prefix}builder", f"{prefix}writer"


def provision_pg_lab(server: Server, markers: dict[str, str]) -> None:
    """PostgreSQL: one database per slot, builder owns the slot schema.

    The builder may create only in its schema; the writer gets DML on what
    the builder creates through default privileges. PUBLIC loses CONNECT on
    every database, so neither role can reach another slot or the
    maintenance databases.
    """
    for db in ("postgres", "template1"):
        admin_sql(server, f"REVOKE CONNECT, TEMP ON DATABASE {db} FROM PUBLIC;")
    for slot in SLOTS:
        builder, writer = principals(slot)
        b_pw, w_pw = read_password(f"{server.name}-{builder}"), read_password(f"{server.name}-{writer}")
        admin_sql(server, f"CREATE DATABASE {slot};")
        admin_sql(server, (
            f"REVOKE ALL ON DATABASE {slot} FROM PUBLIC;\n"
            f"CREATE ROLE {builder} LOGIN PASSWORD '{b_pw}' NOSUPERUSER NOCREATEDB NOCREATEROLE "
            "NOREPLICATION NOBYPASSRLS NOINHERIT;\n"
            f"CREATE ROLE {writer} LOGIN PASSWORD '{w_pw}' NOSUPERUSER NOCREATEDB NOCREATEROLE "
            "NOREPLICATION NOBYPASSRLS NOINHERIT;\n"
            f"GRANT CONNECT ON DATABASE {slot} TO {builder}, {writer};"))
        admin_sql(server, (
            "DROP SCHEMA public;\n"
            "CREATE SCHEMA smt_guard;\n"
            "CREATE TABLE smt_guard.lab_slot (namespace text PRIMARY KEY, marker text NOT NULL);\n"
            f"INSERT INTO smt_guard.lab_slot VALUES ('{slot}', '{markers[slot]}');\n"
            f"GRANT USAGE ON SCHEMA smt_guard TO {builder}, {writer};\n"
            f"GRANT SELECT ON smt_guard.lab_slot TO {builder}, {writer};\n"
            f"CREATE SCHEMA {slot} AUTHORIZATION {builder};\n"
            f"GRANT USAGE ON SCHEMA {slot} TO {writer};\n"
            f"ALTER DEFAULT PRIVILEGES FOR ROLE {builder} IN SCHEMA {slot} "
            f"GRANT SELECT, INSERT, UPDATE, DELETE ON TABLES TO {writer};\n"
            f"ALTER DEFAULT PRIVILEGES FOR ROLE {builder} IN SCHEMA {slot} "
            f"GRANT USAGE, SELECT ON SEQUENCES TO {writer};"), slot)


def provision_mssql_lab(server: Server, markers: dict[str, str]) -> None:
    """SQL Server: one database per slot, builder owns the slot schema.

    Both users default to the slot schema. The column-key VIEW permissions
    SQL Server grants to public are revoked: the scratch allowlist admits
    only CONNECT, VIEW DEFINITION and (builder) CREATE TABLE.
    """
    for slot in SLOTS:
        builder, writer = principals(slot)
        b_pw, w_pw = read_password(f"{server.name}-{builder}"), read_password(f"{server.name}-{writer}")
        admin_sql(server, (
            f"CREATE DATABASE [{slot}];\n"
            f"CREATE LOGIN [{builder}] WITH PASSWORD = '{b_pw}', CHECK_POLICY = OFF, DEFAULT_DATABASE = [{slot}];\n"
            f"CREATE LOGIN [{writer}] WITH PASSWORD = '{w_pw}', CHECK_POLICY = OFF, DEFAULT_DATABASE = [{slot}];"))
        admin_sql(server, (
            f"CREATE USER [{builder}] FOR LOGIN [{builder}] WITH DEFAULT_SCHEMA = [{slot}];\n"
            f"CREATE USER [{writer}] FOR LOGIN [{writer}] WITH DEFAULT_SCHEMA = [{slot}];\n"
            "REVOKE VIEW ANY COLUMN ENCRYPTION KEY DEFINITION FROM public;\n"
            "REVOKE VIEW ANY COLUMN MASTER KEY DEFINITION FROM public;\n"
            "GO\n"
            f"CREATE SCHEMA [{slot}] AUTHORIZATION [{builder}];\n"
            "GO\n"
            "CREATE SCHEMA smt_guard AUTHORIZATION dbo;\n"
            "GO\n"
            "CREATE TABLE smt_guard.lab_slot (namespace sysname NOT NULL PRIMARY KEY, marker char(64) NOT NULL);\n"
            f"INSERT INTO smt_guard.lab_slot VALUES (N'{slot}', '{markers[slot]}');\n"
            f"GRANT SELECT ON smt_guard.lab_slot TO [{builder}], [{writer}];\n"
            f"GRANT CREATE TABLE TO [{builder}];\n"
            f"GRANT SELECT, INSERT, UPDATE, DELETE ON SCHEMA::[{slot}] TO [{writer}];"), slot)


def provision_mysql_lab(server: Server, markers: dict[str, str]) -> dict[str, dict]:
    """MySQL: one database per slot plus the administrator identity views.

    A locked definer account with global PROCESS owns each slot's view. MySQL
    checks PROCESS against the invoker when a view reads INNODB_TABLES
    directly, so, as docs/live-acceptance.md prescribes, the view reads a
    fixed, argument-free SQL SECURITY DEFINER function (READS SQL DATA) that
    holds the slot filter and the sentinel in its body and returns the rows
    as JSON. Only the view definer may execute the function. The scratch
    roles get SELECT and SHOW VIEW on their own view only. Returns each
    slot's MySQLIdentity trust.
    """
    admin_sql(server, (
        "CREATE DATABASE smtguard;\n"
        "CREATE TABLE smtguard.lab_slot (namespace varchar(64) PRIMARY KEY, marker char(64) NOT NULL) ENGINE=InnoDB;\n"
        "CREATE TABLE smtguard.sentinel (id int PRIMARY KEY) ENGINE=InnoDB;\n"
        "CREATE USER 'smtidentity'@'localhost' IDENTIFIED BY '" + secrets.token_hex(24) + "' ACCOUNT LOCK;\n"
        "GRANT PROCESS ON *.* TO 'smtidentity'@'localhost';"))
    sentinel = admin_sql(server, "SELECT TABLE_ID FROM information_schema.INNODB_TABLES "
                                 "WHERE NAME='smtguard/sentinel';")[0][0]
    identities = {}
    for slot in SLOTS:
        builder, writer = principals(slot)
        b_pw, w_pw = read_password(f"{server.name}-{builder}"), read_password(f"{server.name}-{writer}")
        view = f"identity{slot}"
        admin_sql(server, (
            f"CREATE DATABASE `{slot}`;\n"
            f"INSERT INTO smtguard.lab_slot VALUES ('{slot}', '{markers[slot]}');\n"
            # The function runs as the definer, so its PROCESS check passes.
            f"CREATE DEFINER='smtidentity'@'localhost' FUNCTION smtguard.`{view}_rows`() RETURNS json "
            "NOT DETERMINISTIC READS SQL DATA SQL SECURITY DEFINER "
            "RETURN (SELECT JSON_ARRAYAGG(JSON_OBJECT('n', r.n, 'i', r.i, 's', r.s)) FROM ("
            f"SELECT SUBSTRING(t.NAME, {len(slot) + 2}) AS n, CAST(t.TABLE_ID AS CHAR) AS i, 0 AS s "
            f"FROM information_schema.INNODB_TABLES t WHERE t.NAME LIKE '{slot}/%' AND t.NAME NOT LIKE '%#%' "
            # InnoDB full-text auxiliary tables: fts_<16 hex digits>_...
            f"AND t.NAME NOT REGEXP '^{slot}/fts_[0-9a-f]{{16}}_' "
            "UNION ALL SELECT '', CAST(t.TABLE_ID AS CHAR), 1 FROM information_schema.INNODB_TABLES t "
            "WHERE t.NAME = 'smtguard/sentinel') r);\n"
            f"GRANT EXECUTE ON FUNCTION smtguard.`{view}_rows` TO 'smtidentity'@'localhost';\n"
            # UNION ALL keeps the view non-updatable; its second branch is empty.
            f"CREATE DEFINER='smtidentity'@'localhost' SQL SECURITY DEFINER VIEW smtguard.`{view}` AS "
            "SELECT j.n AS table_name, j.i AS table_id, j.s AS is_sentinel FROM JSON_TABLE("
            f"smtguard.`{view}_rows`(), '$[*]' COLUMNS (n varchar(64) PATH '$.n', i varchar(20) PATH '$.i', "
            "s int PATH '$.s')) j UNION ALL SELECT NULL, NULL, NULL FROM DUAL WHERE FALSE;\n"
            f"CREATE USER '{builder}'@'%' IDENTIFIED BY '{b_pw}';\n"
            f"CREATE USER '{writer}'@'%' IDENTIFIED BY '{w_pw}';\n"
            f"GRANT SELECT, CREATE, DROP, REFERENCES, INDEX, LOCK TABLES ON `{slot}`.* TO '{builder}'@'%';\n"
            f"GRANT SELECT, INSERT, UPDATE, DELETE ON `{slot}`.* TO '{writer}'@'%';\n"
            f"GRANT SELECT ON smtguard.lab_slot TO '{builder}'@'%', '{writer}'@'%';\n"
            f"GRANT SELECT, SHOW VIEW ON smtguard.`{view}` TO '{builder}'@'%', '{writer}'@'%';"))
        definer, definition_hex = admin_sql(server, (
            "SELECT DEFINER, HEX(VIEW_DEFINITION) FROM information_schema.VIEWS "
            f"WHERE TABLE_SCHEMA='smtguard' AND TABLE_NAME='{view}';"))[0]
        definition = bytes.fromhex(definition_hex).decode()
        identities[slot] = {"Definer": definer, "DefinitionSHA256": hashlib.sha256(definition.encode()).hexdigest(),
                            "SentinelID": sentinel}
    return identities


def mysql_identity_audit(server: Server) -> dict[str, dict]:
    """Read each slot's identity view and function definitions as they stand.

    SMT pins only the view. docs/live-acceptance.md also asks the
    administrator to verify the function the view reads, so the manifest
    records both and `status` and `sweep` compare them.
    """
    audit: dict[str, dict] = {}
    for slot in SLOTS:
        view = f"identity{slot}"
        rows = admin_sql(server, (
            "SELECT v.DEFINER, v.SECURITY_TYPE, HEX(v.VIEW_DEFINITION), r.DEFINER, r.SECURITY_TYPE, "
            "r.SQL_DATA_ACCESS, HEX(r.ROUTINE_DEFINITION) FROM information_schema.VIEWS v "
            "JOIN information_schema.ROUTINES r ON r.ROUTINE_SCHEMA='smtguard' "
            f"AND r.ROUTINE_NAME='{view}_rows' AND r.ROUTINE_TYPE='FUNCTION' "
            f"WHERE v.TABLE_SCHEMA='smtguard' AND v.TABLE_NAME='{view}';"))
        if len(rows) != 1:
            raise RuntimeError(f"{server.name}: identity view or function for {slot} is missing")
        v_def, v_sec, v_hex, r_def, r_sec, r_access, r_hex = rows[0]
        # Only the view definer may execute the function.
        grantees = admin_sql(server, (
            "SELECT CONCAT(User, '@', Host, ':', Proc_priv) FROM mysql.procs_priv "
            f"WHERE Db='smtguard' AND Routine_name='{view}_rows' ORDER BY 1;"))
        audit[slot] = {"ViewDefiner": v_def, "ViewSecurity": v_sec,
                       "FunctionGrants": [g[0] for g in grantees],
                       "ViewSHA256": hashlib.sha256(bytes.fromhex(v_hex)).hexdigest(),
                       "FunctionDefiner": r_def, "FunctionSecurity": r_sec, "FunctionDataAccess": r_access,
                       "FunctionSHA256": hashlib.sha256(bytes.fromhex(r_hex)).hexdigest()}
    return audit


def check_mysql_identity_audit() -> None:
    """Refuse to go on if a MySQL identity view or function changed."""
    recorded = json.loads((HOME / "manifest.json").read_text()).get("MySQLIdentityAudit")
    if not recorded:
        raise RuntimeError("the manifest has no MySQL identity audit; reprovision the lab")
    current = mysql_identity_audit(server_for("mysql", "lab"))
    for slot, entry in current.items():
        if entry["FunctionGrants"] != ["smtidentity@localhost:Execute"]:
            raise RuntimeError(f"identity function for {slot} is executable beyond its view definer")
    if current != recorded:
        raise RuntimeError("a MySQL identity view or function changed since provisioning; reprovision the lab")
    LOG.info("MySQL identity views and functions match the manifest")


def slot_identity(server: Server, slot: str, marker: str, mysql_identity: dict | None) -> dict:
    """Build the LabTrust entry SMT checks for one slot."""
    builder, writer = principals(slot)
    if server.engine == "postgres":
        server_id, database_id, version, namespace_id = admin_sql(server, (
            "SELECT (pg_catalog.pg_control_system()).system_identifier::text,"
            " (SELECT oid::text FROM pg_catalog.pg_database WHERE datname=current_database()),"
            " current_setting('server_version'),"
            f" (SELECT oid::text FROM pg_catalog.pg_namespace WHERE nspname='{slot}');"), slot)[0]
        b_principal, w_principal = builder, writer
    elif server.engine == "mysql":
        server_id, version = admin_sql(server, "SELECT @@server_uuid, @@version;")[0]
        database_id = namespace_id = slot
        b_principal, w_principal = f"{builder}@%", f"{writer}@%"
    else:
        server_id, database_id, version, namespace_id = admin_sql(server, (
            "SELECT CONVERT(nvarchar(128),SERVERPROPERTY('ServerName')), CONVERT(varchar(24),DB_ID()),"
            " CONVERT(nvarchar(128),SERVERPROPERTY('ProductVersion')),"
            f" CONVERT(varchar(24),SCHEMA_ID('{slot}'));"), slot)[0]
        b_principal, w_principal = builder, writer
    trust = {
        "Resource": {"Engine": server.engine, "Server": server_id, "DatabaseID": database_id, "Database": slot},
        "Route": route(server),
        "Namespace": slot,
        "NamespaceID": namespace_id,
        "MarkerSHA256": hashlib.sha256(marker.encode()).hexdigest(),
        "Version": version,
        "BuilderPrincipal": b_principal,
        "WriterPrincipal": w_principal,
        "BuilderUser": builder,
        "WriterUser": writer,
    }
    if mysql_identity:
        trust["MySQLIdentity"] = mysql_identity
    return trust


# --------------------------------------------------------------------------
# Commands
# --------------------------------------------------------------------------


def cmd_up(_: argparse.Namespace) -> None:
    """Generate TLS and passwords, then start the six containers."""
    private_dir(HOME)
    for name in ("admin-postgres", "admin-mysql", "admin-mssql"):
        password(name)
    ensure_tls()
    compose_env()
    LOG.info("starting containers (SQL Server runs under emulation on Apple silicon and takes a minute)")
    compose("up", "-d")
    wait_ready()


def cmd_provision(args: argparse.Namespace) -> None:
    """Load fixtures, create readers and slots, and write the manifest."""
    manifest_path = HOME / "manifest.json"
    if manifest_path.exists():
        raise RuntimeError("the lab is already provisioned; run `down` then `up` for a fresh lab")
    wait_ready()
    for fixture in FIXTURES:
        load_fixture(fixture)
    for engine in ("postgres", "mysql", "mssql"):
        provision_reader(engine)
    manifest: dict = {"Version": 1, "Metadata": {}, "Slots": {}}
    for fixture in FIXTURES:
        manifest["Metadata"][f"{fixture.engine}/{fixture.name}"] = metadata_identity(fixture)
    for engine in ("postgres", "mysql", "mssql"):
        server = server_for(engine, "lab")
        LOG.info("provisioning scratch slots on %s", server.name)
        markers = {slot: secrets.token_hex(32) for slot in SLOTS}
        identities: dict = {}
        if engine == "postgres":
            provision_pg_lab(server, markers)
        elif engine == "mssql":
            provision_mssql_lab(server, markers)
        else:
            identities = provision_mysql_lab(server, markers)
            manifest["MySQLIdentityAudit"] = mysql_identity_audit(server)
        for slot in SLOTS:
            manifest["Slots"][f"{engine}/{slot}"] = slot_identity(server, slot, markers[slot], identities.get(slot))
    write_private(manifest_path, json.dumps(manifest, indent=2) + "\n")
    LOG.info("wrote %s", manifest_path)


def credential(server: Server, user: str) -> str:
    """A ${file:...} reference to a principal's password file."""
    return "${file:" + str(password(f"{server.name}-{user}")) + "}"


def write_run(directory: Path, fixture: Fixture, target: str, manifest: dict, args: argparse.Namespace) -> None:
    """Write one run's lab-trust file and migration config into directory.

    A run is (source fixture, target engine). The source slot is always
    ``srcslot`` on the source engine's lab server and the target slot is
    ``tgtslot`` on the target engine's, so the same-engine direction uses
    two distinct slots on one server. ``args`` supplies the model roles and
    limits (see the ``trust`` subcommand).
    """
    journal = private_dir(HOME / "journal")
    metas = [server_for(e, "meta") for e in ("postgres", "mysql", "mssql")]
    protected = [m["Resource"] for m in manifest["Metadata"].values()]
    meta = manifest["Metadata"][f"{fixture.engine}/{fixture.name}"]
    src_lab, tgt_lab = server_for(fixture.engine, "lab"), server_for(target, "lab")
    src_alias, tgt_alias = f"{fixture.engine}-srcslot", f"{target}-tgtslot"
    source_slot = manifest["Slots"][f"{fixture.engine}/srcslot"]
    target_slot = manifest["Slots"][f"{target}/tgtslot"]
    trust = {
        "Version": 1,
        "Metadata": meta,
        "Labs": {
            "Version": 1,
            "Source": source_slot,
            "Target": target_slot,
            "Protected": protected,
            "ProtectedAddresses": [m.address for m in metas],
        },
        "SourceAlias": src_alias,
        "TargetAlias": tgt_alias,
        "JournalDirectory": str(journal),
        "SourceCredentials": {"Builder": credential(src_lab, "srcbuilder"),
                              "Writer": credential(src_lab, "srcwriter")},
        "TargetCredentials": {"Builder": credential(tgt_lab, "tgtbuilder"),
                              "Writer": credential(tgt_lab, "tgtwriter")},
    }
    meta_server = server_for(fixture.engine, "meta")
    config = "\n".join([
        "# Generated by labs/loopback/smtlab.py trust. Development lab only.",
        "source:",
        f"  type: {fixture.engine}",
        "  host: 127.0.0.1",
        f"  port: {meta_server.port}",
        f"  database: {fixture.database}",
        f"  schema: {fixture.namespace}",
        f"  user: {READER}",
        f'  password: "{credential(meta_server, READER)}"',
        f"target: {{type: {target}, schema: {TARGET_SCHEMA[target]}}}",
        "ai_migration:",
        f"  translator: {{provider: {args.translator}}}",
        f"  test_author: {{provider: {args.test_author}}}",
        f'  target_version: "{target_slot["Version"]}"',
        "  required_operations: [insert]",
        f"  max_attempts: {args.max_attempts}",
        f"  max_output_tokens: {args.max_output_tokens}",
        f"  scratch: {{source: {src_alias}, target: {tgt_alias}}}",
        "  connections:",
        f"    {src_alias}: {{type: {fixture.engine}, host: 127.0.0.1, port: {src_lab.port}, "
        f"database: srcslot, schema: srcslot}}",
        f"    {tgt_alias}: {{type: {target}, host: 127.0.0.1, port: {tgt_lab.port}, "
        f"database: tgtslot, schema: tgtslot}}",
        "",
    ])
    write_private(directory / "lab-trust.json", json.dumps(trust, indent=2) + "\n")
    write_private(directory / "migration.yaml", config)


def all_fixtures(manifest: dict) -> tuple[Fixture, ...]:
    """The pinned fixtures plus the reduced copies the manifest records."""
    reduced = manifest.get("ReducedFixtures", {})
    return FIXTURES + tuple(Fixture(**fields) for _, fields in sorted(reduced.items()))


def cmd_trust(args: argparse.Namespace) -> None:
    """Write a lab-trust file and a migration config for every run.

    A run is (source fixture, target engine). The source slot is always
    ``srcslot`` on the source engine's lab server and the target slot is
    ``tgtslot`` on the target engine's, so the same-engine direction uses
    two distinct slots on one server.
    """
    manifest = json.loads((HOME / "manifest.json").read_text())
    runs = private_dir(HOME / "runs")
    written = 0
    for fixture in all_fixtures(manifest):
        for target in ("postgres", "mysql", "mssql"):
            run = f"{fixture.name}-{fixture.engine}-{target}"
            write_run(private_dir(runs / run), fixture, target, manifest, args)
            written += 1
    # Provider directory for these runs only, so the lab never reads the
    # operator's own secrets file. The Anthropic and OpenAI keys stay
    # environment references that SMT resolves at call time.
    providers = "\n".join([
        "# Generated by labs/loopback/smtlab.py trust. Point SMT_SECRETS_FILE here.",
        "ai:",
        "  providers:",
        "    local-migration:",
        "      provider: lmstudio",
        "      base_url: http://127.0.0.1:1234/v1",
        f"      model: {args.local_model}",
        f"      timeout_seconds: {args.local_timeout}",
        "    claude-migration:",
        "      provider: anthropic",
        '      api_key: "${env:ANTHROPIC_API_KEY}"',
        f"      model: {args.claude_model}",
        "      timeout_seconds: 180",
        "    openai-migration:",
        "      provider: openai",
        '      api_key: "${env:OPENAI_API_KEY}"',
        f"      model: {args.openai_model}",
        "      timeout_seconds: 180",
        "",
    ])
    write_private(HOME / "smt-secrets.yaml", providers)
    LOG.info("wrote %d runs under %s and the provider file %s", written, runs, HOME / "smt-secrets.yaml")


# Report lines `smt create` prints; the sweep parses only these.
REPORT_PATTERNS = {
    "verdict": re.compile(r'^AI migration "[^"]+" \("[^"]+" to "[^"]+"\): "([a-z_]+)"$'),
    "gaps": re.compile(r"^Gaps (\d+) found, (\d+) verified, (\d+) unverified\. Translator calls (\d+)\.$"),
    "stopped": re.compile(r'^Stopped with "([a-z_]+)"\.$'),
    "catalog_gap": re.compile(r'^Catalog gap .*: "([a-z_]+)"$'),
}


def parse_report(text: str) -> dict:
    """Reduce one `smt create` transcript to the fields the matrix records.

    Catalog gaps are counted by reason. `gaps_*` and `translator_calls` are
    the hybrid renderer-gap counters SMT reports; they stay zero when the
    run stops at admission.
    """
    result: dict = {"verdict": None, "stopped": None, "catalog_gaps": {},
                    "gaps_found": 0, "gaps_verified": 0, "gaps_unverified": 0, "translator_calls": 0}
    for line in text.splitlines():
        if m := REPORT_PATTERNS["catalog_gap"].match(line):
            result["catalog_gaps"][m[1]] = result["catalog_gaps"].get(m[1], 0) + 1
        elif m := REPORT_PATTERNS["verdict"].match(line):
            result["verdict"] = m[1]
        elif m := REPORT_PATTERNS["gaps"].match(line):
            result.update(gaps_found=int(m[1]), gaps_verified=int(m[2]),
                          gaps_unverified=int(m[3]), translator_calls=int(m[4]))
        elif m := REPORT_PATTERNS["stopped"].match(line):
            result["stopped"] = m[1]
    return result


def local_timeout(text: str) -> int:
    """Parse --local-timeout, refusing values SMT would reject at run time."""
    value = int(text)
    if not 1 <= value <= 1800:
        raise argparse.ArgumentTypeError("must be between 1 and 1800 seconds")
    return value


def run_uses_remote_model(run_dir: Path) -> bool:
    """True when a run's roles name a cloud provider entry."""
    text = (run_dir / "migration.yaml").read_text()
    return "claude-migration" in text or "openai-migration" in text


def sweep_runs(args: argparse.Namespace) -> list[Path]:
    """Select trusted runs without allowing reduced copies to stand in for CRM."""
    runs = HOME / "runs"
    if args.full_crm:
        names = {f"crm-{src}-{dst}" for src in TARGET_SCHEMA for dst in TARGET_SCHEMA}
        missing = sorted(name for name in names
                         if not all((runs / name / part).is_file() for part in ("migration.yaml", "lab-trust.json")))
        if missing:
            raise RuntimeError("missing full CRM configurations: " + ", ".join(missing))
        return [runs / name for name in sorted(names)]
    return sorted(p for p in runs.iterdir() if (p / "migration.yaml").is_file() and
                  (not args.only or any(p.name.startswith(prefix) for prefix in args.only)))


def admission_providers(root: Path, reserved: socket.socket) -> Path:
    """Keep both model roles unreachable, including on a host running local models.

    Hold a random loopback port without listening until all children exit.
    Override all three kit aliases in a new file. Leave trust files intact.
    """
    reserved.bind(("127.0.0.1", 0))
    url = f"http://127.0.0.1:{reserved.getsockname()[1]}/v1"
    path = root / "closed-models.yaml"
    providers = ["ai:", "  providers:"]
    for name in ("local-migration", "claude-migration", "openai-migration"):
        providers += [f"    {name}:", "      provider: lmstudio", f"      base_url: {url}",
                      "      model: none", "      timeout_seconds: 5"]
    write_private(path, "\n".join(providers) + "\n")
    return path


def cmd_sweep(args: argparse.Namespace) -> None:
    """Run `smt create --generation hybrid` over the trusted runs.

    Every attempt keeps its own data directory and transcript under
    evidence/<label>/<run>/<n>, so failed attempts are preserved. The
    summary records SMT's own report fields per attempt; the sweep never
    retries, edits or selects anything itself.
    """
    if args.repeat < 1:
        raise RuntimeError("--repeat must be positive")
    if args.all_writes and not args.full_crm:
        raise RuntimeError("--all-writes requires --full-crm")
    runs = sweep_runs(args)
    if not runs:
        raise RuntimeError("no trusted runs match; run `trust` first")
    remote = [p.name for p in runs if not args.admission_only and run_uses_remote_model(p)]
    if remote and not args.allow_remote:
        raise RuntimeError(f"{len(remote)} runs send source DDL to the cloud model; "
                           "pass --allow-remote once the operator has consented")
    label = args.label or time.strftime("sweep-%Y%m%dT%H%M%S", time.gmtime())
    if Path(label).name != label or label in (".", ".."):
        raise RuntimeError("--label must be one directory name")
    check_mysql_identity_audit()
    root = HOME / "evidence" / label
    root.mkdir(mode=0o700, parents=True, exist_ok=False)
    if args.admission_only:
        with socket.socket() as reserved:
            env = {key: os.environ[key] for key in ("PATH", "HOME", "TMPDIR", "LANG") if key in os.environ}
            env["SMT_SECRETS_FILE"] = str(admission_providers(root, reserved))
            run_sweep(args, runs, root, env, [])
        return
    env = dict(os.environ, SMT_SECRETS_FILE=str(HOME / "smt-secrets.yaml"))
    run_sweep(args, runs, root, env, remote)


def run_sweep(args: argparse.Namespace, runs: list[Path], root: Path,
              env: dict[str, str], remote: list[str]) -> None:
    """Set scope and repair budget for the entire batch before invoking SMT."""
    with tempfile.TemporaryDirectory(dir=root) as tmp:
        configs = {}
        for run in runs:
            config = run / "migration.yaml"
            if args.max_test_repairs is not None or args.all_writes:
                # Only the lab's generated configs, with absolute credential
                # references. Never change the originals or the trust files.
                lines = config.read_text().splitlines()
                if lines.count("ai_migration:") != 1 or any(s.lstrip().startswith("max_test_repairs:") for s in lines):
                    raise RuntimeError(f"expected an unmodified lab migration config for {run.name}")
                config = Path(tmp) / run.name / "migration.yaml"
                if args.all_writes:
                    scope = "  required_operations: [insert]"
                    positions = [i for i, line in enumerate(lines) if line.lstrip().startswith("required_operations:")]
                    if (len(positions) != 1 or lines[positions[0]] != scope
                            or positions[0] <= lines.index("ai_migration:")):
                        raise RuntimeError(f"expected one generated insert scope for {run.name}")
                    lines[positions[0]] = "  required_operations: [insert, update, delete]"
                if args.max_test_repairs is not None:
                    lines.insert(lines.index("ai_migration:") + 1, f"  max_test_repairs: {args.max_test_repairs}")
                write_private(config, "\n".join(lines) + "\n")
            configs[run] = config
        record_sweep(args, configs, root, env, remote)


def record_sweep(args: argparse.Namespace, configs: dict[Path, Path], root: Path,
                 env: dict[str, str], remote: list[str]) -> None:
    """Record every requested invocation, including failed admission attempts."""
    smt = Path(args.smt).resolve()
    summary: list[dict] = []
    for run, config in configs.items():
        for attempt in range(1, args.repeat + 1):
            out = root / run.name / str(attempt)
            out.mkdir(mode=0o700, parents=True)
            cmd = [str(smt), "-c", str(config), "create", "--generation", "hybrid",
                   "--lab-trust", str(run / "lab-trust.json"), "--data-dir", str(out)]
            if run.name in remote:
                cmd.append("--allow-cloud")  # SMT's own per-invocation consent
            LOG.info("%s attempt %d", run.name, attempt)
            started = time.monotonic()
            proc = subprocess.run(cmd, env=env, capture_output=True, text=True, check=False)
            transcript = proc.stdout + proc.stderr
            write_private(out / "out.txt", transcript)
            row = {"run": run.name, "attempt": attempt, "seconds": round(time.monotonic() - started, 1),
                   "returncode": proc.returncode, **parse_report(transcript)}
            # A preflight refusal can still identify every table. A missing
            # report is unknown, never evidence of zero model calls.
            reports = list(out.glob("runs/*/ai/report.json"))
            if len(reports) == 1:
                try:
                    report = json.loads(reports[0].read_text())
                    if isinstance(report, dict):
                        tables = report.get("Tables")
                        row["tables"] = len(tables) if isinstance(tables, list) else None
                        row["test_calls"] = report.get("TestCalls")
                        row["ddl_calls"] = report.get("DDLCalls")
                        if args.all_writes:
                            row["required"] = report.get("Required")
                            row["untested"] = report.get("Untested")
                            row["source_coverage"] = {
                                item["Table"]: item.get("SuccessfulOperations")
                                for item in (report.get("SourceCoverage") or [])
                                if isinstance(item, dict) and isinstance(item.get("Table"), str)
                            }
                except (OSError, ValueError):
                    LOG.warning("%s attempt %d: cannot read AI report", run.name, attempt)
            if args.max_test_repairs is not None:
                row["max_test_repairs"] = args.max_test_repairs
            if args.admission_only:
                row["admission_only"] = True
            summary.append(row)
            LOG.info("%s attempt %d: verdict=%s stopped=%s gaps=%d/%d/%d calls=%d", run.name, attempt,
                     row["verdict"], row["stopped"], row["gaps_found"], row["gaps_verified"],
                     row["gaps_unverified"], row["translator_calls"])
    write_private(root / "summary.json", json.dumps(summary, indent=2, sort_keys=True) + "\n")
    LOG.info("wrote %s", root / "summary.json")


def cmd_status(_: argparse.Namespace) -> None:
    """Report container state and whether the lab is provisioned."""
    result = compose("ps", "--format", "{{.Service}}\t{{.State}}", check=False)
    for line in result.stdout.splitlines():
        LOG.info("%s", line)
    LOG.info("provisioned: %s", (HOME / "manifest.json").exists())
    if (HOME / "manifest.json").exists():
        check_mysql_identity_audit()


def cmd_down(_: argparse.Namespace) -> None:
    """Remove the containers, their volumes and the manifest.

    TLS material and passwords stay, so the next `up` reuses the same pins.
    """
    compose("down", "-v", check=False)
    (HOME / "manifest.json").unlink(missing_ok=True)
    LOG.info("lab removed")


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__.split("\n\n")[0])
    parser.add_argument("-v", "--verbose", action="store_true", help="debug logging")
    sub = parser.add_subparsers(dest="command", required=True)
    sub.add_parser("up", help="generate TLS and passwords, start containers").set_defaults(func=cmd_up)
    p = sub.add_parser("provision", help="load fixtures, create readers and slots")
    p.set_defaults(func=cmd_provision)
    t = sub.add_parser("trust", help="write lab-trust and migration config per run")
    t.add_argument("--translator", default="local-migration", help="provider alias for the translator")
    t.add_argument("--test-author", default="local-migration", help="provider alias for the test author")
    t.add_argument("--local-model", default="qwen4-35b-a3b", help="LM Studio model id")
    t.add_argument("--claude-model", default="claude-opus-5-5", help="Anthropic model id")
    # SMT allows a local model up to 30 minutes per request; large suites
    # from local models can take several minutes to write.
    t.add_argument("--local-timeout", type=local_timeout, default=1800,
                   help="seconds per local model request, 1 to 1800 (SMT's limit)")
    t.add_argument("--openai-model", default="gpt-5", help="OpenAI model id (Responses API)")
    t.add_argument("--max-attempts", type=int, default=3)
    t.add_argument("--max-output-tokens", type=int, default=16384)
    t.set_defaults(func=cmd_trust)
    w = sub.add_parser("sweep", help="run smt create --generation hybrid over the runs")
    w.add_argument("--smt", default=str(REPO / "smt"), help="smt binary (default: repo build)")
    selection = w.add_mutually_exclusive_group()
    selection.add_argument("--only", nargs="*", help="run-name prefixes to include")
    selection.add_argument("--full-crm", action="store_true", help="require all nine unreduced CRM directions only")
    w.add_argument("--all-writes", action="store_true",
                   help="require inserts, updates and deletes on every table in --full-crm")
    w.add_argument("--repeat", type=int, default=1, help="attempts per run")
    w.add_argument("--max-test-repairs", type=int, choices=(0, 1, 2),
                   help="set SMT's pre-freeze repair budget for every generated lab config in this sweep")
    w.add_argument("--label", help="evidence directory name")
    models = w.add_mutually_exclusive_group()
    models.add_argument("--allow-remote", action="store_true",
                        help="operator consent to send source DDL (no data) to the cloud model")
    models.add_argument("--admission-only", action="store_true",
                        help="measure hybrid admission with all model routes closed")
    w.set_defaults(func=cmd_sweep)
    # The reduce subcommand lives in its own module, which imports this one.
    import smtlab_reduce
    smtlab_reduce.add_parser(sub)
    sub.add_parser("status", help="show container state").set_defaults(func=cmd_status)
    sub.add_parser("down", help="remove containers and volumes").set_defaults(func=cmd_down)
    args = parser.parse_args(argv)
    logging.basicConfig(level=logging.DEBUG if args.verbose else logging.INFO,
                        format="%(asctime)s %(levelname)s %(message)s", stream=sys.stderr)
    try:
        args.func(args)
    except (RuntimeError, subprocess.CalledProcessError, OSError) as error:
        LOG.error("%s", error)
        return 1
    return 0


if __name__ == "__main__":
    sys.exit(main())
