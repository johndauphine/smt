# Experimental AI migration

The translator proposes target DDL. A separate test author generates synthetic
writes before seeing any candidate. SMT freezes those tests and compares
their effects on independently attested source and target scratch copies.
The intended deployment database stays outside this workflow.

All nine ordered SQL Server, PostgreSQL, and MySQL directions have hermetic
coverage and passed native tests for numeric schemas and a four-table CRM
schema with mixed data types. See the
[feature matrix](experimental-ai-feature-matrix.md) for versions and scope.

## Configure ordinary create

1. Start with the [migration YAML](examples/ai-migration.yaml.example). Use a
   dedicated metadata-only source login and a whole `${env:NAME}` or
   `${file:/absolute/private/path}` reference for its password. Supply the
   target dialect and an optional descriptive schema. The scratch namespaces
   come from administrator trust.
2. Define explicitly named models in `~/.secrets/smt-config.yaml` or the file
   named by `SMT_SECRETS_FILE`. A shared alias supplies both roles using
   separate stateless calls. Use `translator.provider` and
   `test_author.provider` to configure them separately.
3. Obtain the independent [lab trust manifest](examples/ai-lab-trust.json)
   from the lab administrator. The template's endpoint identities,
   certificate pins, base64 CA material and credential references are
   placeholders. Keep the populated file private.
4. Set the trust location once and run ordinary create.

```sh
export SMT_AI_LAB_TRUST=/absolute/private/admin-trust.json
smt -c migration.yaml create
```

`--lab-trust FILE` overrides the environment location for create or replay.
A trust location or a provider key alone leaves an unconfigured create
deterministic. An explicit deterministic pin takes precedence over automatic
selection. AI generation refuses apply, legacy AI review or fixes, opt-in
fidelity, and lossy mapping.

This provider entry uses an existing LM Studio server on literal loopback.
Replace the model ID with the ID reported by that server.

```yaml
ai:
  providers:
    local-migration:
      provider: lmstudio
      base_url: http://127.0.0.1:1234/v1
      model: replace-with-the-loaded-model-id
```

OpenAI Responses is also supported. Configure a named entry with an explicit
model and credential. Every remote route requires per-invocation
`--allow-cloud`, including during a draft. SMT displays the resolved
destinations and schema selectors before disclosure. Both transports disable
redirects. OpenAI Responses sets `store: false`.

## Independent administrator prerequisites

Trust binds the exact server, database, namespace, role, version, and TLS
route. The source hostname and port, database, schema, and login must agree
with that trust. Keep the source and deployment resources on servers outside
the trusted scratch slots. Include their physical identities and network
addresses in `Labs.Protected` and `Labs.ProtectedAddresses`. The lab aliases
and engine order must match migration YAML. Provision a private shared lease
directory for processes using the same labs.

Collect these values through an authorized administration channel before
running SMT.

| Manifest fields | Values |
|---|---|
| `Resource.Engine`, `Server`, `DatabaseID`, `Database` | PostgreSQL system identifier from `pg_control_system()`, database OID and name. SQL Server `SERVERPROPERTY('ServerName')`, `DB_ID()` and database name. MySQL `@@server_uuid` and the exact database name for both ID and name. Store IDs as strings. |
| `Namespace`, `NamespaceID`, `Version` | Schema and schema OID for PostgreSQL, schema and `SCHEMA_ID` for SQL Server, database name for both namespace fields on MySQL. Use the server-reported version string. |
| `Route` | Pinned IP and port, the verified server certificate name, its leaf public key SHA-256 (SPKI DER in hex), and base64 of the trusted CA PEM bytes. Obtain or verify these independently. |
| `Principal`, `User` and lab equivalents | Actual database principal and authenticating login. SQL Server distinguishes `USER_NAME()` and `ORIGINAL_LOGIN()`. MySQL attests the account, including host, returned by `CURRENT_USER()`. |
| `MarkerSHA256` | SHA-256 of the exact 64-character hexadecimal marker text in the administrator's `lab_slot` record, with no newline. |
| `SourceCredentials`, `TargetCredentials` | Separate whole references for the builder and writer roles. Use environment references or owner-private absolute file references. |

On PostgreSQL, both lab accounts need namespace use and a read-only marker
grant. Give only the builder slot creation rights and arrange the writer's
DML privileges on newly created tables and applicable sequences. Restrict
access to other databases, including inherited `PUBLIC` grants. Grant the
metadata reader and lab roles the visibility required for attestation. On
SQL Server, give each role the designated default schema and scoped catalog
visibility. Limit `CREATE TABLE` and schema alteration to the builder and
local DML to the writer. Both roles need read-only marker access. See the
[scratch acceptance contract](live-acceptance.md#experimental-ai-scratch-acceptance)
for marker names and lab restrictions.

For MySQL, each slot needs the administrator-controlled
`smtguard.identity<namespace>` projection. Keep global `PROCESS` with its
independent definer. Both restricted scratch users need `SELECT` and
`SHOW VIEW` on their specific view. SMT verifies `VIEW_DEFINITION`,
`DEFINER`, `SECURITY_TYPE` and `IS_UPDATABLE` before using the projection.
Record the definer and SHA-256 of the exact returned definition text in
`MySQLIdentity.Definer` and `MySQLIdentity.DefinitionSHA256`. Pin the decimal
administrator sentinel ID as `MySQLIdentity.SentinelID`. Cleanup locks the
known tables and rechecks all identities before removal. Missing or ambiguous
evidence retains the lease record. See the MySQL references for
[InnoDB table metadata](https://dev.mysql.com/doc/refman/8.4/en/information-schema-innodb-tables-table.html),
[definer view security](https://dev.mysql.com/doc/refman/8.4/en/create-view.html),
and [table locking and locked-table DDL](https://dev.mysql.com/doc/refman/8.4/en/lock-tables.html).

## Draft, report, and replay

```sh
smt -c migration.yaml create --draft-only
smt ai report --data-dir /absolute/private/evidence --run RUN_ID
smt ai report --bundle /absolute/private/evidence/runs/RUN_ID/ai --json
smt ai replay --data-dir /absolute/private/evidence --run RUN_ID --digest ORIGINAL_SHA256
```

A draft uses a trust manifest containing only `Version` and `Metadata`,
a supported `ai_migration.target_version`, the metadata credential, and the
chosen model roles. It validates both model replies statically and writes
private evidence. It needs no scratch aliases, credentials, lease directory,
checkpoint record, or SQL export. A failed rehearsal never switches to a
draft.

The evidence directory comes from `--data-dir`, the create configuration's
`migration.data_dir`, or `~/.smt`, in that order. For offline commands,
pass `--data-dir` when create used a custom location, or use `--bundle`.
Report reads local files independently of migration configuration, provider
credentials, and lab trust. The `--json` form includes the digest,
authentication flag, scope, counts, and structured observations.

An explicitly selected encrypted profile still needs its decryption key.
Profile reads do not initialize checkpoint state or run migrations. Use a
YAML file when a profile key is unavailable.

A completed private run contains `bundle.json`, `manifest.json`,
`report.json`, and `report.md` under `runs/RUN_ID/ai/`. SMT checks both reports against
the canonical bundle. New Markdown reports format observations as literal
text. For older version 2 evidence, use the offline report command to read
the authenticated bundle directly. Verified runs add
`selected.sql`, retaining the exact candidate bytes. An explicit
`create --out FILE` exports those bytes after verification and successful
history recording. Drafts retain their proposal as `draft.sql`. Differences,
incomplete runs and failures preserve an existing export.

Keep the original SHA-256 independently of the bundle. Alternatively, sign
create with `--evidence-key PRIVATE_PEM` using an Ed25519 PKCS#8 key and
authenticate report or replay with `--verify-key PUBLIC_PEM`. A standalone
private `bundle.json` accepts digest verification. Public-key verification
requires the full run directory. Replay requires a trusted digest or public
key, fresh attestations for the saved engine versions, and the same protected
inventory. It uses the exact selected script and frozen tests, including
holdouts, and records a new linked run without a model or metadata source
connection. Reproducible differences and incomplete evidence retain their
non-success verdicts. A run without a selected script remains available for
offline inspection.

A typed value difference can appear like this in a human-readable report.

```text
Case "route_label" step 1 observed source "accepted" and target "accepted".
  "route"."label" stored value: source "text café", target "text cafe".
```

## Scope, exit codes, and handling evidence

Set `ai_migration.required_operations` to distinct `insert`, `update`, and
`delete` values, or set `migration.Request.Scope.Required` in Go. Omission
selects insert-only. Each required operation needs a positive source write
on every scoped table. Insert-only suites can verify while reporting updates
and deletes untested. Source coverage also lists supplied columns, observed
columns, and attributed rejections. Column and constraint coverage are
informational.

The OpenAI Responses and LM Studio adapters request a strict JSON schema for
test generation. Use a model and server that support structured outputs.
Each `values` or `where` list contains unique column names paired with exact
values. An omitted column can take its default, while an explicit JSON null
tests a null write. A setup step can reference a key from one prior insert in
the same case. Injected Go models retain the column map format.

By default SMT requests one suite. Set `ai_migration.max_test_repairs` or
`migration.Request.MaxTestRepairs` to 1 or 2 to permit that many additional
author calls. Before freezing, SMT can request a replacement for malformed
input, invalid actions, impossible setup writes or missing direct operations.
Each repair uses only format and source catalog checks. The author receives
no candidate SQL, control cases, holdouts or database observations. The final
proposal must pass validation. Only observed source writes establish coverage.
The separate `max_attempts` setting bounds complete DDL proposals.

The proposed count includes duplicate cases excluded from scoring. Eligible
model cases divide into scored and unverified, and scored cases divide into
matches and differences. Reports list duplicate and invalid actions in
decodable proposals. Invalid action suites fail before rehearsal. Controls
and Go-callable `Request.Holdouts` can lower the verdict. Holdouts run after
candidate selection and stay out of correction feedback and the main score.
Rejections match only when the step, verified logical reason and object,
affected rows, and resulting observations agree.

When SQL Server or PostgreSQL reports a numeric overflow without naming
the column, SMT can check numeric operands in the same scratch session. It
performs read-only casts to the types observed in the scratch catalog.
Exactly one assignment must reproduce the native range code and all
numeric predicate casts must succeed. Ambiguous errors remain unverified. These
checks leave the original values and observed table contents unchanged.

MySQL can hide a foreign key name from a restricted writer. For a child
update, SMT requires the missing-parent code and SQLSTATE, one trusted
outgoing key, a direct write to a column of that key and no incoming
relationship that could cause a cascade. An ambiguous rejection cannot
verify a candidate.

Create exits 0 for `verified_for_suite` or a requested `draft_only`.
Differences, inadequate evidence, and refused candidates exit 4.
Configuration or consent failures exit 1. Provider outages and rate limits
use the connection error class. Unconfirmed cleanup exits 3, cancellation
exits 5, history write failure exits 6, and artifact I/O failure exits 7.
See the [CLI exit-code contract](cli.md#exit-codes).

Catalog disclosure includes schema identifiers, type and constraint facts,
and supported exact defaults. DDL corrections can identify a parser location,
an allowlisted database error code, differences in catalog attributes or a
bounded synthetic action and its scratch observations. Application rows, connection strings,
credentials, and raw driver errors stay outside model requests. Evidence
captures candidate and synthetic test content and should stay private.
Rehearsed create and replay record sanitized engine labels, scope, profile
where available, and outcome in SQLite or a configured YAML state file.
Drafts use only their private evidence directory. If state recording fails
after the bundle was saved, use the printed digest to inspect it offline.

## Recovery and local verification

If cleanup is unconfirmed or a process stops before cleanup, leave its
`slot-*.lease` record in place. Have the lab administrator verify the exact
trusted server, database, namespace, marker, active lock owners, and remaining
object identities. Reprovision the disposable lab under fresh independent
trust if ownership evidence is unavailable. Only the administrator should
clear a lease record after confirming cleanup and excluding concurrent
ownership. Start a new run after recovery. See the
[scratch qualification contract](live-acceptance.md#experimental-ai-scratch-acceptance).

Run these checks without database or provider credentials.

```sh
GOWORK=off go test ./experimental/migration ./cmd/smt ./examples/experimental-ai-migration
GOWORK=off go test -v ./experimental/migration -run '^TestOrderedScratchQualificationMatrix$'
proof_dir=$(mktemp -d)
GOWORK=off go run ./examples/experimental-ai-migration "$proof_dir"
smt ai report --data-dir "$proof_dir" --run go-example --json
```

The [native acceptance tests](live-acceptance.md#experimental-ai-scratch-acceptance)
use independently provisioned loopback-only labs. Recorded qualification and
live OpenAI generation are separate gates.

The private file and durable journal paths require owner-only permissions
and directory synchronization. Windows CLI cross-builds passed. Native
execution and private evidence behavior on Windows remain unqualified.
