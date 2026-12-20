"""Reduced source fixtures for the loopback lab: development only.

Phase 5 measures the hybrid migration path on untuned schemas, but SMT
admits a source only when its whole catalog is inside the hybrid scope.
The owner chose to run the live model batches on *reduced* copies of the
fixtures: each copy is the pinned fixture with exactly the objects SMT
reports as catalog gaps removed or neutralized, and every change recorded
so the feature matrix can list it as unverified with its reason.

The reduction is driven by SMT itself. Each round runs ``smt create
--generation hybrid`` on the copy's same-engine direction and reads the
``Catalog gap`` lines it prints; the kit never decides on its own what is
out of scope. The gap-check runs point every model role at a closed
loopback port, so no schema leaves the machine and no model is called,
even on the final round, when admission succeeds and SMT reaches for the
test author.

Actions per gap reason, mildest first. When a gap survives its action,
the next round escalates (a column is dropped; an object is dropped):

* table-level (``non_plain_table``, ``inheritance_requires_adapter``):
  drop the table.
* ``trigger_requires_adapter``: drop the trigger.
* default reasons: drop the column default.
* ``identity_definition_incomplete``: drop the identity property (MySQL:
  ``AUTO_INCREMENT``), keeping the key column.
* ``constraint_or_index_state_requires_adapter`` on SQL Server: re-enable
  the constraint ``WITH CHECK`` so it becomes trusted.
* other column reasons (types, computed columns, column features): drop
  the column with its dependent constraints and indexes.
* other object reasons (predicates, index features): drop the object.

Usage::

    labs/loopback/smtlab.py reduce            # every fixture
    labs/loopback/smtlab.py reduce crm pagila # by fixture name
    labs/loopback/smtlab.py trust             # adds the reduced runs
    labs/loopback/smtlab.py sweep --only crm-reduced-

Each reduced copy is a new database ``<database>_reduced`` on the same
metadata server, recorded in the manifest under ``ReducedFixtures`` and
``Metadata``. The change log is ``$SMTLAB_HOME/reduced/<name>.json``.
"""

from __future__ import annotations

import argparse
import dataclasses
import json
import logging
import os
import re
import subprocess
from pathlib import Path

import smtlab
from smtlab import HOME, READER, REPO, Fixture, admin_sql, server_for

LOG = logging.getLogger("smtlab.reduce")

# Most rounds a reduction may take before it gives up. Each round applies
# every action the previous gap list called for, so a handful suffice.
MAX_ROUNDS = 40

# A loopback port with no listener: model calls fail at connect time.
CLOSED_MODEL_URL = "http://127.0.0.1:9/v1"

GAP_LINE = re.compile(r'^Catalog gap "((?:[^"]|"")*)" "((?:[^"]|"")*)": "([a-z_]+)"$')

# Refusals SMT reports only in its debug log, one per run: hybrid
# admission, the model description and the hybrid skeleton render. Each
# maps to a pseudo-reason the actions below understand.
DEBUG_LINES = (
    (re.compile(r'hybrid admission: default on "([^"]*)"\."([^"]*)"'), "hybrid_default_outside_scope"),
    (re.compile(r'hybrid admission: check "([^"]*)" on "([^"]*)"'), "hybrid_check_outside_scope"),
    (re.compile(r'model description: column "([^"]*)"\."([^"]*)"'), "column_not_describable"),
    (re.compile(r'model description: check "([^"]*)" on "([^"]*)"'), "check_not_describable"),
    (re.compile(r'hybrid skeleton render: physical name collision for index "([^"]*)" on table "([^"]*)"'),
     "index_name_collision"),
    (re.compile(r'hybrid skeleton render: table "([^"]*)": column "([^"]*)"'), "column_not_renderable"),
    (re.compile(r'hybrid skeleton render: (cyclic or missing foreign dependency)'), "foreign_key_cycle"),
)

TABLE_REASONS = {"non_plain_table", "inheritance_requires_adapter"}
DEFAULT_REASONS = {"default_expression_outside_numeric_scope", "typed_default_or_identity_requires_adapter",
                   "hybrid_default_outside_scope"}
OBJECT_REASONS = {
    "hybrid_check_outside_scope", "check_not_describable",
    "text_predicate_outside_neutral_scope", "constraint_or_index_state_requires_adapter",
    "index_features_require_adapter", "filtered_index_requires_adapter",
    "foreign_dependency_or_action_unverified", "check_definition_missing",
}


@dataclasses.dataclass(frozen=True)
class Gap:
    """One ``Catalog gap`` line: an empty object means the table itself."""

    table: str
    object: str
    reason: str


def reduced_fixture(base: Fixture) -> Fixture:
    """The reduced copy's identity: a new database beside the original."""
    database = f"{base.database}_reduced"
    # MySQL uses the database as the namespace; the others keep theirs.
    namespace = database if base.engine == "mysql" else base.namespace
    return dataclasses.replace(base, name=f"{base.name}-reduced", database=database, namespace=namespace,
                               path=base.path, url=base.url)


# --------------------------------------------------------------------------
# Loading the copy
# --------------------------------------------------------------------------


def copy_sql(base: Fixture) -> str:
    """The fixture's SQL, made loadable into a database of another name.

    Sakila creates and selects its own schema; those three statements are
    removed so it loads into the copy's database instead.
    """
    sql = smtlab.fixture_sql(base)
    if base.engine == "mysql" and base.name == "sakila":
        sql, count = re.subn(r"(?im)^\s*(DROP SCHEMA IF EXISTS sakila|CREATE SCHEMA sakila|USE sakila)\s*;", "", sql)
        if count != 3:
            raise RuntimeError(f"sakila: expected 3 schema statements to rewrite, found {count}")
    return sql


def load_copy(base: Fixture, copy: Fixture) -> None:
    """Drop any earlier copy, load the fixture afresh and grant the reader."""
    server = server_for(copy.engine, "meta")
    LOG.info("loading %s into %s.%s", base.name, server.name, copy.database)
    sql = copy_sql(base)
    if copy.engine == "postgres":
        admin_sql(server, f'DROP DATABASE IF EXISTS "{copy.database}" WITH (FORCE);')
        admin_sql(server, f'CREATE DATABASE "{copy.database}";')
        admin_sql(server, sql, copy.database)
        admin_sql(server, f'GRANT CONNECT ON DATABASE "{copy.database}" TO {READER};')
    elif copy.engine == "mysql":
        admin_sql(server, f"DROP DATABASE IF EXISTS `{copy.database}`;\nCREATE DATABASE `{copy.database}`;")
        admin_sql(server, sql, copy.database)
        admin_sql(server, f"GRANT SELECT, SHOW VIEW ON `{copy.database}`.* TO '{READER}'@'%';")
    else:
        admin_sql(server, f"IF DB_ID(N'{copy.database}') IS NOT NULL BEGIN "
                          f"ALTER DATABASE [{copy.database}] SET SINGLE_USER WITH ROLLBACK IMMEDIATE; "
                          f"DROP DATABASE [{copy.database}]; END;\nCREATE DATABASE [{copy.database}];")
        admin_sql(server, sql, copy.database)
        admin_sql(server, f"CREATE USER [{READER}] FOR LOGIN [{READER}];", copy.database)
    grant_reader(copy)


def grant_reader(copy: Fixture) -> None:
    """(Re)grant the metadata reader on the copy's current tables.

    PostgreSQL grants per table, so this runs again after every round in
    case a table was recreated; the others grant on the whole schema.
    """
    server = server_for(copy.engine, "meta")
    if copy.engine == "postgres":
        admin_sql(server, f'GRANT USAGE ON SCHEMA "{copy.namespace}" TO {READER};\n'
                          f'GRANT SELECT ON ALL TABLES IN SCHEMA "{copy.namespace}" TO {READER};', copy.database)
    elif copy.engine == "mssql":
        admin_sql(server, f"GRANT SELECT, VIEW DEFINITION ON SCHEMA::[{copy.namespace}] TO [{READER}];",
                  copy.database)


# --------------------------------------------------------------------------
# Reading gaps through SMT, with every model role closed
# --------------------------------------------------------------------------


def closed_model_secrets() -> Path:
    """A provider file whose roles point at a closed loopback port."""
    path = HOME / "reduce" / "closed-models.yaml"
    smtlab.private_dir(path.parent)
    entries = ["# Generated by labs/loopback/smtlab.py reduce. No model is reachable.", "ai:", "  providers:"]
    for name in ("local-migration", "claude-migration"):
        entries += [f"    {name}:", "      provider: lmstudio", f"      base_url: {CLOSED_MODEL_URL}",
                    "      model: none", "      timeout_seconds: 5"]
    smtlab.write_private(path, "\n".join(entries) + "\n")
    return path


def read_gaps(copy: Fixture, manifest: dict, smt: Path, secrets: Path, round_no: int) -> list[Gap]:
    """Run SMT on the copy's same-engine direction and parse its gap lines."""
    run_dir = smtlab.private_dir(HOME / "reduce" / f"{copy.name}-{copy.engine}")
    settings = argparse.Namespace(translator="local-migration", test_author="local-migration",
                                  max_attempts=1, max_output_tokens=1024)
    smtlab.write_run(run_dir, copy, copy.engine, manifest, settings)
    out = smtlab.private_dir(run_dir / f"round{round_no}")
    cmd = [str(smt), "--verbosity", "debug", "-c", str(run_dir / "migration.yaml"), "create", "--generation", "hybrid",
           "--lab-trust", str(run_dir / "lab-trust.json"), "--data-dir", str(out)]
    proc = subprocess.run(cmd, env=dict(os.environ, SMT_SECRETS_FILE=str(secrets)),
                          capture_output=True, text=True, check=False)
    transcript = proc.stdout + proc.stderr
    smtlab.write_private(out / "out.txt", transcript)
    gaps = []
    for line in transcript.splitlines():
        if m := GAP_LINE.match(line):
            gaps.append(Gap(m[1].replace('""', '"'), m[2].replace('""', '"'), m[3]))
    if not gaps:
        # Admission passed the catalog checks; look for a later refusal.
        for line in transcript.splitlines():
            for pattern, reason in DEBUG_LINES:
                if m := pattern.search(line):
                    if reason == "foreign_key_cycle":
                        gaps.append(Gap("", "", reason))
                    elif reason in ("column_not_describable", "hybrid_default_outside_scope", "column_not_renderable"):
                        gaps.append(Gap(m[1], m[2], reason))
                    else:
                        gaps.append(Gap(m[2], m[1], reason))
    if not gaps and "Catalog gap" not in transcript and proc.returncode != 0 and "Stopped with" not in transcript:
        # No gap list and no report: SMT failed before admission. Show why.
        raise RuntimeError(f"{copy.name}: smt failed before admission: {transcript.strip()[-1500:]}")
    return gaps


# --------------------------------------------------------------------------
# Actions, per engine
# --------------------------------------------------------------------------


def quote(engine: str, name: str) -> str:
    """Quote one identifier in engine's dialect."""
    if engine == "postgres":
        return '"' + name.replace('"', '""') + '"'
    if engine == "mysql":
        return "`" + name.replace("`", "``") + "`"
    return "[" + name.replace("]", "]]") + "]"


def literal(name: str) -> str:
    """A SQL string literal for a catalog name."""
    return "'" + name.replace("'", "''") + "'"


class Reducer:
    """Applies reduction actions to one copy and logs each one."""

    def __init__(self, copy: Fixture):
        self.copy = copy
        self.engine = copy.engine
        self.server = server_for(copy.engine, "meta")
        self.log: list[dict] = []

    def sql(self, text: str) -> list[list[str]]:
        return admin_sql(self.server, text, self.copy.database)

    def table(self, name: str) -> str:
        if self.engine == "mysql":
            return quote("mysql", name)
        return f"{quote(self.engine, self.copy.namespace)}.{quote(self.engine, name)}"

    def record(self, round_no: int, gap: Gap, action: str, reasons: list[str]) -> None:
        LOG.info("round %d: %s %s.%s (%s)", round_no, action, gap.table, gap.object or "*", ", ".join(reasons))
        self.log.append({"round": round_no, "table": gap.table, "object": gap.object,
                         "reasons": reasons, "action": action})

    # ---- tables and triggers ----

    def drop_table(self, table: str) -> None:
        if self.engine == "postgres":
            self.sql(f"DROP TABLE IF EXISTS {self.table(table)} CASCADE;")
        elif self.engine == "mysql":
            self.sql(f"SET FOREIGN_KEY_CHECKS=0;\nDROP TABLE IF EXISTS {self.table(table)};")
        else:
            self.sql(self.mssql_drop_foreign_keys(f"fk.referenced_object_id = OBJECT_ID({literal(self.table(table))})")
                     + f"\nDROP TABLE IF EXISTS {self.table(table)};")

    def drop_trigger(self, table: str, trigger: str) -> None:
        if self.engine == "postgres":
            self.sql(f"DROP TRIGGER IF EXISTS {quote('postgres', trigger)} ON {self.table(table)};")
        elif self.engine == "mysql":
            self.sql(f"DROP TRIGGER IF EXISTS {quote('mysql', trigger)};")
        else:
            self.sql(f"DROP TRIGGER IF EXISTS {quote('mssql', self.copy.namespace)}.{quote('mssql', trigger)};")

    # ---- columns ----

    def drop_default(self, table: str, column: str) -> None:
        if self.engine == "mssql":
            self.sql(f"""DECLARE @sql nvarchar(max) = N'';
SELECT @sql += N'ALTER TABLE {self.table(table).replace("'", "''")} DROP CONSTRAINT ' + QUOTENAME(dc.name) + N';'
FROM sys.default_constraints dc
WHERE dc.parent_object_id = OBJECT_ID({literal(self.table(table))})
  AND dc.parent_column_id = COLUMNPROPERTY(dc.parent_object_id, {literal(column)}, 'ColumnId');
EXEC sp_executesql @sql;""")
        else:
            self.sql(f"ALTER TABLE {self.table(table)} ALTER COLUMN {quote(self.engine, column)} DROP DEFAULT;")

    def drop_identity(self, table: str, column: str) -> None:
        if self.engine == "postgres":
            self.sql(f"ALTER TABLE {self.table(table)} ALTER COLUMN {quote('postgres', column)} DROP IDENTITY IF EXISTS;")
        elif self.engine == "mysql":
            row = self.sql(f"SELECT COLUMN_TYPE, IS_NULLABLE FROM information_schema.COLUMNS WHERE "
                           f"TABLE_SCHEMA={literal(self.copy.database)} AND TABLE_NAME={literal(table)} "
                           f"AND COLUMN_NAME={literal(column)};")
            if not row:
                return
            column_type, nullable = row[0]
            null = "NULL" if nullable == "YES" else "NOT NULL"
            # Same type and nullability, without AUTO_INCREMENT. Foreign
            # keys stay valid because the type does not change.
            self.sql(f"SET FOREIGN_KEY_CHECKS=0;\nALTER TABLE {self.table(table)} MODIFY {quote('mysql', column)} "
                     f"{column_type} {null};")
        else:
            # SQL Server cannot remove IDENTITY from a column in place.
            self.drop_column(table, column)

    def drop_column(self, table: str, column: str) -> None:
        try:
            self.drop_column_only(table, column)
        except RuntimeError as error:
            if "only data column" not in str(error) and "only column" not in str(error):
                raise
            # A table cannot lose its last column; drop the table instead.
            LOG.info("%s.%s is the table's last column; dropping the table", table, column)
            self.drop_table(table)

    def drop_column_only(self, table: str, column: str) -> None:
        if self.engine == "postgres":
            self.sql(f"ALTER TABLE {self.table(table)} DROP COLUMN IF EXISTS {quote('postgres', column)} CASCADE;")
        elif self.engine == "mysql":
            self.mysql_drop_column(table, column)
        else:
            self.mssql_drop_column(table, column)

    def mysql_drop_column(self, table: str, column: str) -> None:
        """Drop a MySQL column after the foreign keys and checks that name it."""
        schema = literal(self.copy.database)
        foreign = self.sql(
            "SELECT DISTINCT TABLE_NAME, CONSTRAINT_NAME FROM information_schema.KEY_COLUMN_USAGE "
            f"WHERE TABLE_SCHEMA={schema} AND REFERENCED_TABLE_NAME IS NOT NULL AND ("
            f"(TABLE_NAME={literal(table)} AND COLUMN_NAME={literal(column)}) OR "
            f"(REFERENCED_TABLE_NAME={literal(table)} AND REFERENCED_COLUMN_NAME={literal(column)}));")
        statements = [f"ALTER TABLE {self.table(t)} DROP FOREIGN KEY {quote('mysql', c)};" for t, c in foreign]
        checks = self.sql(
            "SELECT tc.CONSTRAINT_NAME, cc.CHECK_CLAUSE FROM information_schema.TABLE_CONSTRAINTS tc "
            "JOIN information_schema.CHECK_CONSTRAINTS cc ON cc.CONSTRAINT_SCHEMA=tc.CONSTRAINT_SCHEMA "
            "AND cc.CONSTRAINT_NAME=tc.CONSTRAINT_NAME "
            f"WHERE tc.TABLE_SCHEMA={schema} AND tc.TABLE_NAME={literal(table)} AND tc.CONSTRAINT_TYPE='CHECK';")
        statements += [f"ALTER TABLE {self.table(table)} DROP CHECK {quote('mysql', name)};"
                       for name, clause in checks if f"`{column}`" in clause]
        statements.append(f"ALTER TABLE {self.table(table)} DROP COLUMN {quote('mysql', column)};")
        self.sql("\n".join(statements))

    def mssql_drop_foreign_keys(self, where: str) -> str:
        """T-SQL that drops the foreign keys matching where (alias fk)."""
        return f"""DECLARE @fk nvarchar(max) = N'';
SELECT @fk += N'ALTER TABLE ' + QUOTENAME(OBJECT_SCHEMA_NAME(fk.parent_object_id)) + N'.'
    + QUOTENAME(OBJECT_NAME(fk.parent_object_id)) + N' DROP CONSTRAINT ' + QUOTENAME(fk.name) + N';'
FROM sys.foreign_keys fk WHERE {where};
EXEC sp_executesql @fk;"""

    def mssql_drop_column(self, table: str, column: str) -> None:
        """Drop a SQL Server column after every object that depends on it.

        Order matters: foreign keys on or to the column, then defaults and
        checks, then indexes and key constraints that contain it.
        """
        target = literal(self.table(table))
        name = literal(column)
        self.sql(f"""DECLARE @oid int = OBJECT_ID({target});
DECLARE @cid int = COLUMNPROPERTY(@oid, {name}, 'ColumnId');
IF @cid IS NOT NULL
BEGIN
  DECLARE @sql nvarchar(max) = N'';
  SELECT @sql += N'ALTER TABLE ' + QUOTENAME(OBJECT_SCHEMA_NAME(fk.parent_object_id)) + N'.'
      + QUOTENAME(OBJECT_NAME(fk.parent_object_id)) + N' DROP CONSTRAINT ' + QUOTENAME(fk.name) + N';'
  FROM sys.foreign_keys fk
  WHERE EXISTS (SELECT 1 FROM sys.foreign_key_columns k WHERE k.constraint_object_id = fk.object_id
      AND ((k.parent_object_id = @oid AND k.parent_column_id = @cid)
        OR (k.referenced_object_id = @oid AND k.referenced_column_id = @cid)));
  EXEC sp_executesql @sql;
  SET @sql = N'';
  SELECT @sql += N'ALTER TABLE ' + {target} + N' DROP CONSTRAINT ' + QUOTENAME(dc.name) + N';'
  FROM sys.default_constraints dc WHERE dc.parent_object_id = @oid AND dc.parent_column_id = @cid;
  SELECT @sql += N'ALTER TABLE ' + {target} + N' DROP CONSTRAINT ' + QUOTENAME(cc.name) + N';'
  FROM sys.check_constraints cc WHERE cc.parent_object_id = @oid AND (cc.parent_column_id = @cid
      OR EXISTS (SELECT 1 FROM sys.sql_expression_dependencies d WHERE d.referencing_id = cc.object_id
          AND d.referenced_id = @oid AND d.referenced_minor_id = @cid));
  SELECT @sql += CASE WHEN i.is_primary_key = 1 OR i.is_unique_constraint = 1
      THEN N'ALTER TABLE ' + {target} + N' DROP CONSTRAINT ' + QUOTENAME(i.name) + N';'
      ELSE N'DROP INDEX ' + QUOTENAME(i.name) + N' ON ' + {target} + N';' END
  FROM sys.indexes i WHERE i.object_id = @oid AND i.name IS NOT NULL AND EXISTS (
      SELECT 1 FROM sys.index_columns ic WHERE ic.object_id = @oid AND ic.index_id = i.index_id
      AND ic.column_id = @cid);
  SET @sql += N'ALTER TABLE ' + {target} + N' DROP COLUMN ' + QUOTENAME({name}) + N';';
  EXEC sp_executesql @sql;
END;""")

    # ---- constraints and indexes ----

    def foreign_keys(self) -> list[tuple[str, str, str]]:
        """(table, constraint, referenced table) for every foreign key."""
        if self.engine == "mysql":
            return [tuple(r) for r in self.sql(
                "SELECT TABLE_NAME, CONSTRAINT_NAME, REFERENCED_TABLE_NAME FROM "
                f"information_schema.REFERENTIAL_CONSTRAINTS WHERE CONSTRAINT_SCHEMA={literal(self.copy.database)};")]
        if self.engine == "postgres":
            return [tuple(r) for r in self.sql(
                "SELECT c.relname, k.conname, f.relname FROM pg_constraint k JOIN pg_class c ON c.oid=k.conrelid "
                "JOIN pg_class f ON f.oid=k.confrelid JOIN pg_namespace n ON n.oid=c.relnamespace "
                f"WHERE k.contype='f' AND n.nspname={literal(self.copy.namespace)};")]
        return [tuple(r) for r in self.sql(
            "SELECT OBJECT_NAME(parent_object_id), name, OBJECT_NAME(referenced_object_id) FROM sys.foreign_keys "
            f"WHERE OBJECT_SCHEMA_NAME(parent_object_id)={literal(self.copy.namespace)};")]

    def break_foreign_key_cycle(self) -> tuple[str, str]:
        """Drop one foreign key on a reference cycle; return (table, key).

        The hybrid renderer orders tables parent first, so it refuses a
        cycle. A cycle between tables is broken first; a table that
        references itself only when no longer cycle remains.
        """
        keys = self.foreign_keys()
        edges: dict[str, list[tuple[str, str]]] = {}
        for table, name, parent in keys:
            if table != parent:
                edges.setdefault(table, []).append((parent, name))
        state: dict[str, int] = {}

        def visit(node: str) -> tuple[str, str] | None:
            state[node] = 1
            for parent, name in sorted(edges.get(node, [])):
                if state.get(parent) == 1:
                    return node, name
                if parent not in state and (found := visit(parent)):
                    return found
            state[node] = 2
            return None

        found = next((f for node in sorted(edges) if node not in state and (f := visit(node))), None)
        if found is None:
            found = next(((t, n) for t, n, p in sorted(keys) if t == p), None)
        if found is None:
            raise RuntimeError(f"{self.copy.name}: SMT reports a foreign key cycle the kit cannot find")
        self.drop_object(*found)
        return found

    def rename_index(self, table: str, name: str) -> None:
        """Give an index a name of its own, apart from a same-named key.

        MySQL names a foreign key's supporting index after the key; the
        hybrid renderer keeps one name space, so the index is renamed.
        """
        if self.engine == "mysql":
            self.sql(f"ALTER TABLE {self.table(table)} RENAME INDEX {quote('mysql', name)} "
                     f"TO {quote('mysql', name + '_idx')};")
        else:
            self.drop_object(table, name)

    def trust_constraint(self, table: str, name: str) -> None:
        # The constraint may already be gone with a column dropped earlier.
        self.sql(f"IF EXISTS (SELECT 1 FROM sys.objects WHERE name = {literal(name)} AND parent_object_id = "
                 f"OBJECT_ID({literal(self.table(table))}))\n"
                 f"  ALTER TABLE {self.table(table)} WITH CHECK CHECK CONSTRAINT {quote('mssql', name)};")

    def drop_object(self, table: str, name: str) -> None:
        if self.engine == "postgres":
            self.sql(f"ALTER TABLE {self.table(table)} DROP CONSTRAINT IF EXISTS {quote('postgres', name)} CASCADE;\n"
                     f"DROP INDEX IF EXISTS {quote('postgres', self.copy.namespace)}.{quote('postgres', name)} CASCADE;")
        elif self.engine == "mysql":
            kind = self.sql(f"SELECT CONSTRAINT_TYPE FROM information_schema.TABLE_CONSTRAINTS WHERE "
                            f"TABLE_SCHEMA={literal(self.copy.database)} AND TABLE_NAME={literal(table)} "
                            f"AND CONSTRAINT_NAME={literal(name)};")
            kind = kind[0][0] if kind else "INDEX"
            clause = {"CHECK": "CHECK", "FOREIGN KEY": "FOREIGN KEY", "PRIMARY KEY": "PRIMARY KEY"}.get(kind, "INDEX")
            target = "" if clause == "PRIMARY KEY" else " " + quote("mysql", name)
            self.sql(f"SET FOREIGN_KEY_CHECKS=0;\nALTER TABLE {self.table(table)} DROP {clause}{target};")
        else:
            target = literal(self.table(table))
            self.sql(f"""IF EXISTS (SELECT 1 FROM sys.objects WHERE name = {literal(name)}
    AND parent_object_id = OBJECT_ID({target}))
BEGIN
  {self.mssql_drop_foreign_keys(f"fk.referenced_object_id = OBJECT_ID({target}) AND fk.key_index_id = "
                                f"INDEXPROPERTY(OBJECT_ID({target}), {literal(name)}, 'IndexID')")}
  ALTER TABLE {self.table(table)} DROP CONSTRAINT {quote('mssql', name)};
END
ELSE IF INDEXPROPERTY(OBJECT_ID({target}), {literal(name)}, 'IndexID') IS NOT NULL
  DROP INDEX {quote('mssql', name)} ON {self.table(table)};""")

    # ---- one round ----

    def apply(self, round_no: int, gaps: list[Gap], history: dict[tuple[str, str], int]) -> None:
        """Apply one action per (table, object), escalating repeat gaps."""
        grouped: dict[tuple[str, str], list[str]] = {}
        for gap in gaps:
            grouped.setdefault((gap.table, gap.object), []).append(gap.reason)
        dropped_tables = set()
        for (table, obj), reasons in sorted(grouped.items()):
            gap = Gap(table, obj, reasons[0])
            seen = history.get((table, obj), 0)
            history[(table, obj)] = seen + 1
            if table in dropped_tables:
                continue
            if reasons == ["foreign_key_cycle"]:
                table, obj = self.break_foreign_key_cycle()
                self.record(round_no, Gap(table, obj, reasons[0]), "drop foreign key in a cycle", reasons)
            elif not obj or TABLE_REASONS & set(reasons):
                self.drop_table(table)
                dropped_tables.add(table)
                self.record(round_no, gap, "drop table", reasons)
            elif reasons == ["index_name_collision"]:
                self.rename_index(table, obj)
                self.record(round_no, gap, "rename index", reasons)
            elif reasons == ["trigger_requires_adapter"]:
                self.drop_trigger(table, obj)
                self.record(round_no, gap, "drop trigger", reasons)
            elif set(reasons) <= OBJECT_REASONS:
                if seen == 0 and self.engine == "mssql" and reasons == ["constraint_or_index_state_requires_adapter"]:
                    self.trust_constraint(table, obj)
                    self.record(round_no, gap, "re-enable WITH CHECK", reasons)
                else:
                    self.drop_object(table, obj)
                    self.record(round_no, gap, "drop constraint or index", reasons)
            elif seen == 0 and set(reasons) <= DEFAULT_REASONS:
                self.drop_default(table, obj)
                self.record(round_no, gap, "drop default", reasons)
            elif seen == 0 and reasons == ["identity_definition_incomplete"]:
                self.drop_identity(table, obj)
                self.record(round_no, gap, "drop identity", reasons)
            else:
                # Out-of-scope or unrenderable types, computed columns, column features, or
                # a gap that survived its milder action.
                self.drop_column(table, obj)
                self.record(round_no, gap, "drop column", reasons)


# --------------------------------------------------------------------------
# The subcommand
# --------------------------------------------------------------------------


def reduce_fixture(base: Fixture, smt: Path, secrets: Path) -> dict:
    """Build, reduce and register one copy; return its change log."""
    manifest_path = HOME / "manifest.json"
    manifest = json.loads(manifest_path.read_text())
    copy = reduced_fixture(base)
    load_copy(base, copy)
    manifest.setdefault("ReducedFixtures", {})[copy.name + "/" + copy.engine] = dataclasses.asdict(copy)
    manifest["Metadata"][f"{copy.engine}/{copy.name}"] = smtlab.metadata_identity(copy)
    smtlab.write_private(manifest_path, json.dumps(manifest, indent=2) + "\n")
    reducer = Reducer(copy)
    history: dict[tuple[str, str], int] = {}
    for round_no in range(1, MAX_ROUNDS + 1):
        gaps = read_gaps(copy, manifest, smt, secrets, round_no)
        LOG.info("%s/%s round %d: %d catalog gaps", copy.name, copy.engine, round_no, len(gaps))
        if not gaps:
            break
        reducer.apply(round_no, gaps, history)
        grant_reader(copy)
    else:
        raise RuntimeError(f"{copy.name}/{copy.engine}: gaps remain after {MAX_ROUNDS} rounds; "
                           f"see {HOME / 'reduce' / (copy.name + "-" + copy.engine)}")
    record = {"fixture": f"{base.engine}/{base.name}", "copy": copy.database, "rounds": round_no,
              "changes": reducer.log}
    path = smtlab.private_dir(HOME / "reduced") / f"{copy.name}-{copy.engine}.json"
    smtlab.write_private(path, json.dumps(record, indent=2) + "\n")
    LOG.info("%s/%s admitted after %d rounds with %d changes; wrote %s", copy.name, copy.engine,
             round_no, len(reducer.log), path)
    return record


def cmd_reduce(args: argparse.Namespace) -> None:
    """Build reduced copies of the fixtures SMT does not yet admit whole."""
    if not (HOME / "manifest.json").exists():
        raise RuntimeError("the lab is not provisioned; run `provision` first")
    smt = Path(args.smt).resolve()
    secrets = closed_model_secrets()
    chosen = [f for f in smtlab.FIXTURES if not args.fixtures or f.name in args.fixtures]
    if not chosen:
        raise RuntimeError(f"no fixture matches {args.fixtures}")
    for base in chosen:
        reduce_fixture(base, smt, secrets)
    LOG.info("run `trust` to write the reduced runs, then `sweep --only <name>-reduced-`")


def add_parser(sub: argparse._SubParsersAction) -> None:
    """Register the ``reduce`` subcommand on smtlab's parser."""
    r = sub.add_parser("reduce", help="build reduced fixture copies driven by SMT's catalog gaps")
    r.add_argument("fixtures", nargs="*", help="fixture names (default: all)")
    r.add_argument("--smt", default=str(REPO / "smt"), help="smt binary (default: repo build)")
    r.set_defaults(func=cmd_reduce)
