# Experimental AI migration

With migration roles configured, `auto` uses hybrid generation for a live
catalog. The renderer writes the target DDL and the translator fills
eligible expression gaps. To keep whole-script generation, including for
existing profiles, select `--generation ai` or set `schema_generation.mode`
to `ai`. A separate test author generates synthetic writes before seeing
any candidate. SMT freezes those tests and compares
their effects on independently attested source and target scratch copies.
The intended deployment database stays outside this workflow.

All nine ordered SQL Server, PostgreSQL, and MySQL directions have hermetic
coverage. Whole-script mode passed a live
[15-table survey schema](experimental-ai-feature-matrix.md#ordinary-cli-survey-schema)
in all nine directions. The [full CRM hybrid results](experimental-ai-feature-matrix.md#full-crm-hybrid-admission)
show nine first-attempt passes and nine matching model-free replays with
inserts, direct updates and child-first deletes on all 15 tables. Each
direction also matched 15 rejected updates to required columns.

### Cross-engine verification

When the native pair rules prevent a translation, hybrid runs can use the
[shared insert domain](experimental-ai-feature-matrix.md#shared-insert-domain)
or the [shared write domain](experimental-ai-feature-matrix.md#shared-write-domain).
The first is the default operation scope. For the second, set
`ai_migration.required_operations` to `[insert, update, delete]`. It requires
a complete [connected scenario](#connected-tables). Partial combinations
of operations still require native pair support.

Read `Shared insert scope` or `Shared write scope` in the CLI and
`Limitations` in the report alongside the verdict. Only the frozen
examples are verified. General collation behaviour, explicit identities,
automatic timestamp updates and unexercised cascades need separate tests.

SMT requests a replacement test proposal for values outside the shared
domain, subject to the configured repair budget. An unsupported mapping,
a change in a constraint or a failed read-back still prevents verification.
Replay checks the saved scope, limitations, actions and selection.

## Configure ordinary create

1. For a live source, start with the [migration YAML](examples/ai-migration.yaml.example). Use a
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

OpenAI Responses and the Anthropic Messages API are also supported.
Configure a named entry with an explicit model and credential. Every remote
route requires per-invocation `--allow-cloud`, including during a draft. SMT
displays the resolved destinations and schema selectors before disclosure.
Every transport disables redirects. OpenAI Responses sets `store: false`.

```yaml
ai:
  providers:
    claude-migration:
      provider: anthropic
      api_key: ${env:ANTHROPIC_API_KEY}
      model: claude-opus-5-5
```

The Anthropic route sends the key in `x-api-key` and pins API version
`2026-10-21`. A role's `reasoning` maps to `output_config.effort`: `low`,
`medium` or `high`. Leave it unset for the model's default. Current Claude
models cannot turn thinking off, so `reasoning: off` is refused. The
request's output bound covers thinking and text together, so raise
`ai_migration.max_output_tokens` above the 8192 default for Claude roles
on larger schemas; a reply cut off at the bound is reported as truncated.

## Use a source SQL file

For an existing schema script, use the [file configuration](examples/ai-source-file.yaml.example).
Set only the dialect under `source`. Configure the target dialect, provider
and two administrator-approved scratch aliases. The following example uses
a local model and the checked-in synthetic [ocean survey](../testdata/survey/postgres.sql).

```sh
smt -c migration.yaml create --generation ai --source-ddl testdata/survey/postgres.sql \
  --lab-trust /absolute/private/admin-trust.json \
  --data-dir /absolute/private/evidence --out /absolute/private/translated.sql
```

Add `--allow-cloud` only for a permitted remote disclosure. Both labs still
require independent trust, protected resources, TLS, a lease directory,
and credentials for distinct roles. The `Metadata` section can be omitted
in file mode. If present it must still identify a protected server. File
mode never opens a live source connection. It refuses live source settings,
table filters, `--source-schema`, `--draft-only` and deterministic generation.

Supply one regular UTF-8 file up to 256 KiB and 20,000 lexical tokens.
SMT reads it once, validates the entire script before connecting and records
its SHA-256 in the catalog provenance. It loads the exact statement spans
in an empty source lab and reads back the engine's catalog. It confirms
cleanup before model calls. Subsequent source trials verify fresh copies
against that catalog. A live source is also checked for drift at the end.

- Use unqualified local names of up to 63 ASCII letters, digits or
  underscores, starting with a letter or underscore. MySQL table names
  require a lowercase letter first and at most 48 lowercase letters,
  digits or underscores in total. Define tables before referencing them.
- Separate statements with semicolons. Line comments beginning with `--` and a space are
  allowed between statements. No client directives, executable comments,
  schema creation, drops, routines, queries or data statements are accepted.
- Use the declarations and pinned collations in the
  [feature matrix](experimental-ai-feature-matrix.md#mixed-order-and-payment-schemas).
  Use numeric literal defaults and checks comparing a column with a
  numeric literal, optionally joined with `AND`. The input supports table
  constraints, inline primary and unique keys and, on SQL Server and
  PostgreSQL, inline references to a declared column.
- Use named secondary indexes. SQL Server and PostgreSQL accept separate
  `CREATE INDEX` and `ALTER TABLE ... ADD CONSTRAINT` statements. MySQL
  requires indexes and constraints inside `CREATE TABLE` to protect the
  InnoDB table identity. Include indexes covering foreign keys. Additional
  implicit indexes can cause a structural mismatch.

The same engine and metadata checks apply to both input paths. A general
database dump may contain unsupported declarations. SMT stops on a gap.
For example, MySQL auto-increment, computed columns, arbitrary string
defaults, timezone-aware timestamps and cross-engine bounded strings are
outside the current ordinary translator. SQL Server metadata readers should
have `VIEW DEFINITION` scoped to the selected schema. SMT pins SQL Server
session options including `ARITHABORT ON` on metadata and lab connections.
This changes no database or server defaults.

## Verify the deterministic renderer

`--verify` checks the DDL that deterministic `smt create` would generate,
using the same scratch labs, frozen suite and evidence as AI generation.
SMT renders the candidate itself from the checked source catalog, so the
run has no translator and makes no correction attempts.

```sh
smt -c migration.yaml create --generation deterministic --verify \
  --lab-trust /absolute/private/admin-trust.json \
  --data-dir /absolute/private/evidence
```

- The configuration keeps its `ai_migration` block. Only the test author
  is described, given credentials and called. Add `--allow-cloud` when that
  role is remote.
- The renderer runs with legacy fidelity and refuses unknown types, as
  ordinary deterministic create does. A configuration that selects opt-in
  fidelity, lossy fallback or legacy AI review is refused rather than
  verified under different settings.
- The candidate is rendered unqualified and runs in the leased namespace.
  SMT refuses catalogs outside the closed scope before any statement runs:
  computed columns, filtered or expression indexes, unsupported defaults,
  and checks or names the renderer could not reproduce exactly.
- A verified result can be exported with `--out` and replayed with
  `smt ai replay`. Replay renders the candidate again from the saved
  catalog and runs only identical bytes. A newer renderer version refuses
  the replay.
- Known renderer gaps are reported as differences, not hidden. Collation
  ([#271](https://github.com/johndauphine/smt/issues/271)) and identity
  seed and mode ([#270](https://github.com/johndauphine/smt/issues/270))
  are not yet carried through.

Nothing is written to or applied on the configured target.

## Hybrid generation

Hybrid generation is experimental. SMT's deterministic renderer writes all
the DDL it can. The translator writes only fragments at the gaps the
renderer refuses: column defaults and check predicates. Each fragment must
pass the fragment grammar for its gap and target before SMT places it.

```sh
smt -c migration.yaml create --generation hybrid \
  --lab-trust /absolute/private/admin-trust.json \
  --data-dir /absolute/private/evidence
```

- The configuration and consent are those of AI generation: an
  `ai_migration` block with both roles, and `--allow-cloud` when a role is
  remote. Omitted mode and `auto` select hybrid with these roles.
- It needs native scratch and a live source catalog, so `--draft-only` and
  `--source-ddl` require explicit whole-script mode. SMT never falls back
  to another generation mode. Nothing is applied.
- SMT checks the whole source catalog before asking either model. An
  unsupported type, collation, identity, computed expression or predicate
  can block admission. `catalog_outside_hybrid_scope` lists catalog
  findings, which can include potential default gaps. The renderer only
  counts gaps after admission. See the [feature matrix](experimental-ai-feature-matrix.md).
- See [hybrid column support](experimental-ai-feature-matrix.md#hybrid-column-support)
  for native type, default, identity and generated expression limits.
  SMT checks the source declaration and the scratch read-back. Use an
  explicit UUID on every insert into a column with a random UUID default.
  Omit computed columns from inserts and updates. Some domains, including
  PostgreSQL arrays and MySQL ENUM and SET, require the same engine.
- SQL Server targets refuse cycles or multiple paths for the same cascading
  action. MySQL hybrid builds use parent-first order with inline foreign
  keys and checks. Cycles are refused. Keep the attested privileges below.
- The report lists every gap with its status and reason, then
  `Gaps N found, N verified, N unverified. Translator calls N.`, also for
  a schema with no gaps, which makes no translator call. Any unverified gap caps the run at
  `incomplete`, so SQL is written with `--out` only when every gap is
  verified and the verdict is `verified_for_suite`.
- `smt ai replay` renders the selected attempt again from the saved
  catalog and fills, without a model. Compare the original digest using
  the [replay instructions](#draft-report-and-replay).

For each gap, check whether source writes exercised it, whether the tests
could detect its absence, and whether the same cases matched on the target.
See [gap reasons](experimental-ai-stop-codes.md#gap-verification) and
[connected scenarios](#connected-tables). A successful insert-only run
still leaves updates and deletes untested. An accepted wider target type
can still fail a negative probe if it accepts a value the source rejects.

Budget for up to `max_test_repairs + 2` author calls, including the one
shared source-based repair, and up to `max_attempts` translator calls
when there are gaps. Each call can wait up to 30 minutes on a literal
loopback IP or 3 minutes on a remote route. A hostname such as
`localhost` does not qualify for the loopback exception. With one test
repair and three translation attempts, six slow local calls alone could
take three hours. Database work and replay take additional time.

The separate legacy `--apply-suggested` flag is deprecated and scheduled
for removal in the next major version. It can include marked, unverified
expressions in a deterministic preview for manual review. SMT refuses
`--apply-suggested --apply` before connecting.

## Independent administrator prerequisites

Trust binds the exact server, database, namespace, role, version, and TLS
route. For live input, the source host, port, database, schema and login must agree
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

For MySQL, the builder must have exactly `SELECT, CREATE, DROP, REFERENCES,
INDEX, LOCK TABLES` on the scratch database. Have the lab administrator
update older slots missing `INDEX`. Keep `ALTER` excluded. The writer
needs `SELECT, INSERT, UPDATE, DELETE`. Each slot also needs the administrator-controlled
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
smt -c migration.yaml create --generation ai --draft-only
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

Use the [stop-code reference](experimental-ai-stop-codes.md) for
preflight refusals, provider errors, suite findings and replay stops.

Set `ai_migration.required_operations` to distinct `insert`, `update`, and
`delete` values, or set `migration.Request.Scope.Required` in Go. Omission
selects insert-only. Each required operation needs a positive source write
on every scoped table. Insert-only suites can verify while reporting updates
and deletes untested. Source coverage also lists supplied columns, observed
columns, and attributed rejections. Column and constraint coverage are
informational.

### Connected tables

For 7 through 40 tables with an acyclic dependency graph, insert-only runs
can share setup across the entire schema. With all three operations requested,
each table also needs a primary key and a writable non-key column. For these
runs SMT asks the author for one short sequence per table. It validates the
actions, orders inserts parent first, schedules updates and required-field
null probes, then schedules deletes child first. Insert-only runs stop after
the inserts. Other scopes and layouts use independent cases capped at six
steps each. Filters on a live source must include required parent tables.

The connected sequence counts as one frozen case. Each update and delete
selects the actual inserted primary key, including every composite part.
A positive update must change at least one of the assigned columns.
For a clock column, supply distinct fixed values on insert and update so
SMT can compare the actual timestamps. Cross-engine suites using the
shared write domain require this for every MySQL `ON UPDATE` clock.
Before freezing, SMT can request a replacement suite when a clock value
is missing or an update repeats the inserted values.
Every planned null probe
must produce a verified source rejection on the intended column with no
change to any observed table. Later writes still count. A positive update
may change only the columns listed for its table. Foreign key columns are
never listed, because each parent has only one row. Neither is a column
that another table references, unless the reference has
`ON UPDATE CASCADE` into a column that is neither part of the child's
primary key nor referenced itself. A new run on a schema with a table
that has no listed column, such as a link table, uses independent cases
instead. A connected scenario frozen by an earlier run still replays.

If the connected sequence fails on the source, SMT asks the test author
for one replacement suite. The request names only the failing step's
table, operation and position (`connected_source_step_failed`), and
never what the source observed. This repair does not count against
`MaxTestRepairs`. The report records the replaced suite's digest and
source issue under `DiscardedSuites`. A second failure stops translation.

A connected proposal may also add up to eight independent rejection cases
after its one case per table. Their IDs start with `reject_`, a prefix no
table case may use. Each has at most six steps, inserts its own parents
and ends with one write that should be rejected. They freeze as ordinary
cases beside the connected sequence, so rejection coverage does not
shrink as the schema grows. A table more than five parents deep cannot
fit its own setup into six steps.

In a hybrid run, the test author's request also lists the gaps by source
name: ID, kind, table, and the column or check. It never includes a
fill, a target name or the source expression. A default gap needs an
insert that omits its column. A check gap needs an accepted write to its
table and a case that breaks the check. Before freezing, SMT can spend a
`MaxTestRepairs` repair on a gap the proposal does not plan to cover
(`gap_coverage_not_planned`, with the gap ID only). This review never
stops the run: if the replacement fails, SMT keeps the earlier proposal.
A rejection case that cannot freeze is dropped, and other findings in
rejection cases are advisory in the same way.

After the source reference, each gap of a hybrid run gets a status:
`verified`, or `unverified` with a reason. `gap_not_exercised`: no
confirmed source case drove it (a default needs an accepted insert that
omits its column; a check needs a write that changed a row of its table
and a rejection that names it). `gap_tests_insensitive`: the suite cannot
tell the gap from its absence (the default stored NULL).
`gap_not_rehearsed`: no attempt reached behavioural comparison.
`gap_behaviour_differs`: a case that exercised the gap did not match the
source. `gap_not_judged`: the run stopped before the gates ran. A gap that
is not verified caps the run at `incomplete`, and behaviour corrections
never name a gap the suite does not cover.

A run gets one source-based test repair, shared between a failed
connected scenario and the gap gates. When gaps are not exercised or not
sensitive, SMT asks the test author for one replacement suite, with
`gap_coverage_unconfirmed` and the gap IDs only. This repair also never
stops the run: if the replacement cannot be proposed or frozen, or its
connected scenario fails on the source, or it leaves at least as many
gaps uncovered, SMT keeps the
earlier suite and records the replacement under `DiscardedSuites`
(`gap_repair_failed` or `gap_repair_not_better`). Scratch and cleanup
failures still stop the run. Read the action and rejection counts
alongside the case count. A passing suite covers only the tested values
and operations. It cannot establish equivalence for every possible write.

### Text constraints in hybrid verification

SMT identifies case checks, hexadecimal colors and the supported
PostgreSQL email pattern from the source constraint. A column name alone
never enables any of these rules. The test author receives the
[checked text domain](experimental-ai-feature-matrix.md#checked-text-in-hybrid-mode)
for each affected column. The renderer preserves the check and the
comparison collation on a matching engine.

For each supported email constraint in an insert suite, SMT derives
three independent controls from one proposed valid insert. They cover a second
at sign, a missing literal dot and embedded whitespace. Each control
keeps the required setup and changes only the address. Both source
observations must identify the expected check. The target must match
the reason and resulting state. A failed control prevents verification.
The controls are frozen, replayed and excluded from the model case
counts. Updates and deletes require separate scope and evidence.

### Model replies and scoring

The OpenAI Responses, Anthropic Messages and LM Studio adapters request a
strict JSON schema for test generation and hybrid fragments. Use a model and
server that support structured outputs. The Anthropic API compiles a subset
of JSON Schema, so that adapter drops length, count and pattern bounds from
the schema it sends. SMT's own decoder still enforces every one of them on
the reply.
Each `values` or `where` list contains unique column names paired with exact
values. An omitted column can take its default, while an explicit JSON null
tests a null write. A setup step can reference a key from one prior insert in
the same case. Injected Go models retain the column map format.

By default SMT requests one suite. Set `ai_migration.max_test_repairs` or
`migration.Request.MaxTestRepairs` to 1 or 2 to permit that many additional
author calls. Before freezing, SMT can request a replacement for malformed
input, invalid actions, impossible setup writes or missing direct operations.
Each repair uses only format and source catalog checks. The author receives
no candidate SQL, control cases, holdouts or database observations. The one
connected repair described above adds one more author call, and names only
the failing step's position. The final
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
