# SMT v1 Live Acceptance Gates

The default `go test ./...` suite is hermetic. Live database and live AI checks
are release gates that must be invoked explicitly.

All release-gate artifacts are written under `.acceptance-artifacts/` so CI can
archive the directory.

The separate [behavioral acceptance suite](behavioral-acceptance.md) freezes live
source observations before evaluating unchanged generated SQL. It includes
simple-schema and edge-case tiers plus checked create/introspect/drift/sync
validation. Its pinned Azure SQL Edge ARM64 evidence supplements, and does not
replace, the supported-server CRM matrix below. A candidate that cannot apply
has unverified behavioral cases, not a fabricated behavioral failure count.

## StackOverflow2010 No-AI Gate

This gate proves the historical SQL Server to PostgreSQL no-AI path.

Required services:

- SQL Server with the `StackOverflow2010` database loaded.
- PostgreSQL with an existing target database, default `postgres`.

Command:

```bash
make test-so2010
```

Important environment variables:

```bash
SO2010_MSSQL_HOST=localhost
SO2010_MSSQL_PORT=1433
SO2010_MSSQL_DB=StackOverflow2010
SO2010_MSSQL_USER=sa
SO2010_MSSQL_PASS=TestPass2024
SO2010_PG_HOST=localhost
SO2010_PG_PORT=5432
SO2010_PG_DB=postgres
SO2010_PG_USER=postgres
SO2010_PG_PASS=TestPass2024
SO2010_PG_SCHEMA=so2010_accept
```

Artifact:

```text
.acceptance-artifacts/so2010/so2010_verification.json
```

## CRM Matrix Gate

This gate exercises every supported source-to-target permutation:

| Case | Source | Target |
|------|--------|--------|
| `mssql-to-mssql` | SQL Server | SQL Server |
| `mssql-to-postgres` | SQL Server | PostgreSQL |
| `mssql-to-mysql` | SQL Server | MySQL |
| `postgres-to-mssql` | PostgreSQL | SQL Server |
| `postgres-to-postgres` | PostgreSQL | PostgreSQL |
| `postgres-to-mysql` | PostgreSQL | MySQL |
| `mysql-to-mssql` | MySQL | SQL Server |
| `mysql-to-postgres` | MySQL | PostgreSQL |
| `mysql-to-mysql` | MySQL | MySQL |

Start local disposable services:

```bash
make test-dbs-up
make mysql-test-up
```

Load the CRM fixtures, then run:

```bash
make test-dbs-wait
make test-crm-fixtures-load
make test-crm-acceptance
```

`make test-crm-ci` runs the same sequence from a clean Docker environment.

Optional live AI review for the CRM matrix:

```bash
SMT_E2E_CRM=1 \
SMT_E2E_CRM_AI=1 \
SMT_E2E_CRM_AI_PROVIDER=anthropic-sonnet5 \
go test -timeout 45m -count=1 -v -run TestCRM_DeterministicAcceptanceMatrix ./internal/orchestrator/
```

Use `SMT_E2E_CRM_CASE=mssql-to-mssql` to run one representative path and
`SMT_E2E_CRM_AI_MODE=fail` to exercise fail-mode review without forcing known
semantic-warning cases to block the entire matrix.

The Go acceptance harness verifies table presence plus columns, max length,
precision/scale, nullability, identity, timezone class, default-expression
class, primary keys, secondary indexes, foreign keys, and check-constraint
presence. Default expressions use the same deterministic class comparison as AI
review. Computed-column expression and storage-class equivalence is not a v1
release claim; the legacy shell helper remains a smoke tool for the SQL Server
to PostgreSQL path.

Manual CLI configs for representative paths live in `testdata/crm/configs/`.

Artifact:

```text
.acceptance-artifacts/crm/crm_acceptance_matrix.json
```

## Live AI Smoke Gate

This gate is optional for normal development but required before publishing a
v1 release candidate that advertises live AI review/advisory behavior.

Configure `~/.secrets/smt-config.yaml` or point `SMT_SECRETS_FILE` at an
equivalent secrets file with a valid default provider:

```yaml
ai:
  default_provider: anthropic
  providers:
    anthropic:
      api_key: "..."
      model: claude-sonnet-4-6
    anthropic-sonnet5:
      provider: anthropic
      api_key: "..."
      model: claude-sonnet-5
      max_tokens: 16384
```

Command:

```bash
make test-live-ai
```

The test runs only when `SMT_LIVE_AI=1` is set by the make target. It verifies:

- `AITypeMapper.CallAI` reaches the configured provider and returns parseable
  JSON.
- The AI DDL parser returns structured columns for a small PostgreSQL table.
- AI failure diagnosis returns `cause`, `suggestions`, `confidence`, and
  `category`.
- AI expression-fix suggestion returns parseable JSON and passes
  `ValidateTargetExpression`.

The report records provider name, model, and pass metadata only. It does not
record prompts, raw responses, API keys, or full provider error bodies.

Artifact:

```text
.acceptance-artifacts/ai/live_ai_smoke.json
```

## Experimental AI scratch acceptance

The hermetic scratch tests use scripted SQL connections and require neither a
database nor a model. They exercise exact candidate bytes, typed parameters,
identity reset, privilege refusals, cancellation and cleanup quarantine.
Both the numeric and mixed CRM suites passed all nine directions and
model-free replay on the versions in the
[feature matrix](experimental-ai-feature-matrix.md).

The opt-in `smt_scratch_integration` suite takes a private, explicitly named
synthetic JSON manifest through `SMT_AI_SCRATCH_ACCEPTANCE_MANIFEST`. It
refuses non-loopback addresses and never loads legacy profiles or secrets.
Each entry carries `Options` using `NativeScratchOptions` with synthetic
credentials and a `JournalDir`. Supply exactly one entry for all nine ordered
directions, including the three same-engine controls. `TestNativeScratchAcceptance` emits
versioned `qualification evidence` records in verbose test output. Missing lab
pairs or MySQL identity attestations fail manifest preflight. Each cell
uses a recorded independent test suite and exercises the candidate parser, source-native copies, default and cascade defects,
correction, privilege separation, and model-free replay. It consumes no model
credits and provisions no databases.

The separate `TestOpenAIScratchAcceptance` gate spends OpenAI credits and
sends synthetic schema metadata and bounded correction evidence to the
OpenAI Responses API. Use it only with approval for both the lab and the
disclosure. Set the same private lab manifest as above and supply
`SMT_AI_OPENAI_ACCEPTANCE_MODEL`, `SMT_AI_OPENAI_ACCEPTANCE_KEY` and
`SMT_AI_OPENAI_ACCEPTANCE_DIR` through the process environment. Choose a
fresh absolute output directory under a private parent. Keep credentials out
of shell history, logs and evidence.

```sh
GOWORK=off go test -tags smt_scratch_integration -count=1 -timeout=75m -v \
  ./experimental/migration -run '^TestOpenAIScratchAcceptance$'
```

Both roles use independent requests to the specified model with low reasoning
effort. Each pair permits one proposal and up to two pre-freeze test repairs,
then up to four complete DDL attempts. Check the reported model ID, call
counts and outcomes in the log. Success requires direct insert, update and
delete coverage on every table, matching behavior on the frozen suite, and
an authenticated replay on fresh sessions with zero further model calls.
Keep the printed digests separately from the private evidence directory.

### Mixed CRM acceptance

This suite uses a synthetic order and payment schema adapted from
`testdata/crm`. Its four tables use explicit keys, exact decimals, Unicode,
binary receipts, dates, local timestamps, numeric defaults and named
constraints. Use the same isolated nine-pair lab manifest as above.

```sh
GOWORK=off go test -tags smt_scratch_integration -count=1 -timeout=75m -v \
  ./experimental/migration -run '^TestNativeMixedScratchAcceptance$'
```

This gate uses fixed proposals. For fresh test cases and DDL, explicitly
set `SMT_AI_OPENAI_ACCEPTANCE_MODEL`, `SMT_AI_OPENAI_ACCEPTANCE_KEY` and
`SMT_AI_MIXED_ACCEPTANCE_DIR` in the test process environment. Use a new
absolute directory under a private parent. The live gate spends provider
credits and requires the same lab and remote disclosure approval as the
numeric gate. Run one gate at a time on each lab.

```sh
GOWORK=off go test -tags smt_scratch_integration -count=1 -timeout=75m -v \
  ./experimental/migration -run '^TestOpenAIMixedScratchAcceptance$'
```

Both gates require direct inserts, updates and deletes on each table.
Two fixed controls independently check updates and deletes cascading
through composite keys, exact stored values and rejection of zero quantity
by the named check constraint. Controls do not contribute to generated
case counts or satisfy the direct write requirement.

### Ordinary CLI survey acceptance

Exercise the built `smt` executable on all nine ordered engine pairs.
The [synthetic survey schemas](../testdata/survey/) use 15 tables, 179
columns, 24 foreign keys, 24 secondary indexes, 13 numeric checks, 10
unique constraints and 15 primary keys. Composite references connect
samples, aliquots and assays. Inputs include explicit integer keys, exact
numeric amounts and coordinates, multilingual text, binary payloads,
calendar dates and local timestamps at two precisions.

1. Build once with `make build`. Record the executable and input digests.
   Obtain permission for isolated labs and any remote schema disclosure.
2. Provision two empty attested slots per direction and prepare independent
   manifests, credential references and private evidence directories as
   described in the [operator guide](experimental-ai-migration.md).
   Use separate physical servers for protected live sources. As a lab
   administrator, load only the corresponding synthetic source SQL into
   each new isolated source. Give SMT a read-only metadata login. For a
   file-input run, use the [file configuration](examples/ai-source-file.yaml.example)
   instead and supply `--generation ai --source-ddl testdata/survey/ENGINE.sql`.
3. Configure the source, target dialect and two model roles for each pair.
   Set `required_operations: [insert, update, delete]`, `max_attempts: 5`,
   `max_test_repairs: 2` and `max_output_tokens: 32768`. Use a provider
   timeout suitable for long replies, up to 180 seconds. A remote run
   spends provider credits. No reference scripts or proposed tests are
   supplied to the executable.
4. Run `create --generation ai` once per pair for this whole-script
   benchmark. Continue the matrix after a failed pair only
   with independent slots. Retain every failure. For a successful pair,
   use the original digest for a separate model-free replay. For example,
   with a live synthetic source and approved cloud provider, use the
   following commands in a fresh private working directory for one pair.
   Keep the original log and digest independently. Run replay only after a
   successful create.

```sh
smt --state-file "$PWD/history.db" -c migration.yaml create --generation ai \
  --lab-trust "$PWD/trust.json" --data-dir "$PWD/evidence" \
  --allow-cloud --out "$PWD/result.sql" >create.log 2>&1

digest=$(awk '/^Evidence SHA-256 / {print $3}' create.log)
smt --state-file "$PWD/history.db" ai replay \
  --lab-trust "$PWD/trust.json" --data-dir "$PWD/evidence" \
  --bundle "$PWD"/evidence/runs/*/ai/bundle.json --digest "$digest"
```

Require `verified_for_suite`, no coverage gaps and exact exported bytes
matching the selected script. For this schema each pair needs 15 direct
inserts, 15 changed rows, 15 attributed required-column rejections with
unchanged state, and 15 deletes. Check the two source recordings, accepted
and rejected target effects, replay digest linkage, frozen suite identity,
catalog checks and empty labs with clear journals. Report first-attempt
passes, recoveries and failures separately. Outside guidance, editing a
candidate, choosing a response, or retrying an individual direction
invalidates an autonomous claim. This gate exercises the ordinary CLI.
The CRM gate below has a wider fixture-specific grammar.

### Full 15-table CRM acceptance

For the ordinary hybrid executable, use the
[full CRM loopback sweep](../labs/loopback/README.md#full-crm-admission)
with `--full-crm --all-writes`. See the [measured scope and limitations](experimental-ai-feature-matrix.md#full-crm-hybrid-admission).
Keep those results separate from the fixture-specific gate below.

This test-only gate exercises all 14 CRM tables and the type smoke table
from the three native [CRM fixtures](../testdata/crm/README.md). It has
its own fixture-specific grammar and observation code. It shares the
scratch manifest, TLS checks, roles, leases, catalog reader and cleanup
with the smaller suites. It cannot load application data, accept a custom
source or deploy a candidate. Ordinary CLI and Go planning retain their
[existing feature limits](experimental-ai-feature-matrix.md).

Use a private parent directory, the loopback labs below and explicit
authorization to send the pinned synthetic SQL files to OpenAI. Use UTC
on both connections. MySQL requires strict mode, identity increment and
offset of one, SQL notes enabled and room for at least two diagnostics.
The gate checks the builder and writer independently before creating
tables. Supply `SMT_AI_OPENAI_ACCEPTANCE_MODEL` and
`SMT_AI_OPENAI_ACCEPTANCE_KEY` through the process environment. Generation spends credits. Point
`SMT_AI_SCRATCH_ACCEPTANCE_MANIFEST` at a private nine-pair manifest, as
described [below](#scratch-lab-provisioning). Run the following command
from a clean checkout. The output directory must be new and absolute.

```sh
set -eu
umask 077
export SMT_AI_FULL_CRM_AUTONOMOUS="$(mktemp -d)/run"
make test-ai-crm
```

The command runs the entire matrix once, with up to three concurrent
model requests. It serializes database sessions across directions so a
manifest may reuse slots. Every occurrence of the same scratch database
must use the same lease journal directory to preserve quarantine across
directions. All pairs undergo attestation and source catalog
inspection before disclosure. Each independent author gets at most three
calls, including any repairs prompted by protocol or source schema findings.
The author sees no candidate, database observations or translation feedback.
All author calls finish before SMT records the accepted suites in
`frozen.json` and starts any translation. A failed proposal fails its pair.
The remaining pairs keep their own results.

For each frozen suite SMT observes the source twice on fresh leases.
An unstable reference or invalid scenario stops that direction. The same
bounded translation loop used by the experimental planner requests up to five
complete scripts per direction. SMT supplies only the previous candidate
and bounded diagnostics from the grammar, recognized DDL rejections, catalog
comparison or behavioral checks. It never patches a response. A direction stops
on repeated scripts, unverified provider identity, uncertain execution,
unconfirmed cleanup, unstable replay or exhaustion. For a successful
direction the script passes the full grammar and catalog checks and matches
all 60 generated actions and every applicable email check, with stable
repeats on both sides. No model calls occur during replay. The maximum
request count is 72 across nine directions.

Only the PostgreSQL fixture defines `chk_emp_email` and `chk_cust_email`.
For each of its three target engines, SMT also tries 12 invalid addresses
on each of the two rows after the successful updates. Six contain an
embedded space, tab, line feed, vertical tab, form feed or carriage return.
The others exercise missing or repeated separators and empty address parts.
The source and target must reject each bound update through the same named
check and leave all 15 tables unchanged. A confirmed target acceptance
triggers a translation retry with the field and failure category. The
test suite stays frozen. An unverified source, ambiguous rejection or
incomplete observation stops the direction.

**Interpreting the result**

- A complete matrix reports 540 generated actions in `Matched` and 72
  additional controls in `EmailChecks`. Replays do not increase either count.
- The process exits successfully only when all nine directions pass.
  A skipped test, a reused output directory or missing evidence fails the gate.
  `matrix.json` records every direction, attempt, response digest, applied
  feedback and stop reason. `FirstPass` requires one call per role. `Passed`
  includes automatic repairs. Review failed directions even if others pass.
- A successful matrix emits `input.json` with SMT's selected response pins
  and prints its digest. Preserve the complete private run directory and
  the separately recorded matrix and input digests. Paths in the manifest
  are absolute. Keep generated SQL, tests and observations out of Git.
- A person or outside assistant choosing a candidate, supplying a correction
  or restarting an individual direction disqualifies that run as autonomous.
  Keep such investigations separate. After a fix, launch a fresh full matrix.

The older `TestGenerateFullCRM`, `TestFullCRMValidate`, `TestFullCRMBuild`
and `TestFullCRMBehavior` gates remain available for diagnostics and
reproducing previously saved evidence. For model-free verification, supply
the successful input file in `SMT_AI_FULL_CRM_INPUT`, its independently
recorded digest in `SMT_AI_FULL_CRM_SHA256`, the original model name and
the scratch manifest. Unset the OpenAI key and use a fresh absolute
`SMT_AI_FULL_CRM_RESULTS` directory for each build or behavior invocation.
Autonomous qualification rejects these manual input, result, role and
generation settings.

```sh
GOWORK=off go test -tags smt_scratch_integration -count=1 -timeout=40m -v \
  ./experimental/migration -run '^TestFullCRMBehavior$'
```

Each candidate must parse in full before execution. Only 15 ordered table
declarations are allowed, plus the 15 exact, unqualified index declarations
required for MySQL → PostgreSQL. Target table and column names must match
the lowercased source names. This includes unquoted names on MySQL and
SQL Server. PostgreSQL arrays are limited to the
fixture's `text[]` and `bigint[]`. The runner submits each original statement
span intact and checks the live catalog. Preserve the fixture's named
checks and their referenced columns. Additional domain checks may have
their own names. The behavior gate uses the original source twice, then
the identical candidate twice, starting empty each time. It verifies
explicit clock and UUID inputs against the source and compares the target
catalog with that source before the first candidate write. On MySQL, the
runner checks the `DEFAULT_GENERATED` flag so a string such as `'uuid()'`
cannot stand in for a UUID generator.
Each action runs as the restricted writer. A match requires the same outcome,
affected row count and full stored state. A failed update must identify the
same required column and leave every table unchanged. MySQL Note 1265 is
recorded only for the fixture's generated two-place line total when exact
arithmetic independently confirms rounding. Other truncation diagnostics
stop the run. The full scope and limitations are in the
[feature matrix](experimental-ai-feature-matrix.md#full-crm-fixture).

### Scratch lab provisioning

Each slot uses a dedicated database and an administrator-provisioned
namespace, a read-only `lab_slot` marker in the separate administrator
schema, verified TLS with an independent CA and server key pin, and distinct
construction and test principals. The fixed marker table is
`smt_guard.lab_slot` on PostgreSQL and SQL Server, or
`smtguard.lab_slot` on MySQL. It provides one `namespace` and 64-digit hex
`marker` row per authorized namespace. The manifest records the SHA-256 of the
marker, server/database/namespace identities, actual principal names, TLS
route, and disallowed resources. Administrator provisioning and removal are
outside the integration suite. In SQL Server, the builder owns only the
designated schema so its newly created tables have the expected owner. Use
slot-local rights for validation and remove inherited grants that exceed
the scratch privilege allowlist. On PostgreSQL, keep the scratch schema free
of relations, routines, operators and types. The runner sets the search
path to that schema alone so PostgreSQL searches `pg_catalog` implicitly
before the writable schema.

The numeric suite exercises bounded integers and exact decimals, numeric defaults,
primary and unique constraints, composite foreign keys, and referential
actions. MySQL directions run the same common cases with explicit parent IDs.
Generated identity gets its own probe in the four PostgreSQL and SQL Server
directions. The mixed CRM suite uses explicit IDs in every direction.

For MySQL, provision an exclusive scratch database, one builder principal,
one writer principal, and a slot-specific read-only definer view named
`smtguard.identity<namespace>`. Pin its actual `INFORMATION_SCHEMA.VIEWS`
definer and SHA-256 of its `VIEW_DEFINITION` in `MySQLIdentity`. The view
projects `table_name`, decimal `table_id`, and `is_sentinel`. It exposes only
ordinary local InnoDB tables in that slot and a single sentinel row using
the ID of an immutable administrator-owned InnoDB table, an empty name, and
a true sentinel flag. Pin that decimal value as `SentinelID`. The view must
report `SQL SECURITY DEFINER` and be read-only. Keep the view, sentinel, and
definer outside the scratch roles' control. Give both roles only `SELECT`
and `SHOW VIEW` on that specific view, plus the read-only slot marker grant.
Give the builder `SELECT, CREATE, DROP, REFERENCES, INDEX, LOCK TABLES` on the scratch
database and the writer `SELECT, INSERT, UPDATE, DELETE` there. Keep global
`PROCESS` on the separately administered definer. No peer principal or
administrator session may write or rebuild tables while SMT owns the slot.

MySQL 8.0 and later can check `PROCESS` against the invoker when the view
reads `INNODB_TABLES` directly (observed on 8.4). For those servers, the slot-filtered definer view
can call a fixed, argument-free, administrator-owned
`SQL SECURITY DEFINER` function declared `READS SQL DATA`. Fix its slot and
sentinel in the function body. Grant routine execution only to the view
definer, and keep the function and view immutable during the lease.
Independently verify both definitions when provisioning and auditing the
lab. This is part of the administrator's identity projection. Candidate
DDL stays under the plain parser.

The builder uses one bounded write-lock statement for the lease tables. The
writer independently rechecks all identities and the plain InnoDB shape under
those locks. The builder drops only those locked tables in child-first order.
An unavailable, changed, partitioned, or ambiguous identity blocks removal.
Keep standalone indexes and rebuilding DDL outside this MySQL scratch subset.
The shape check gets engine and base-table type from
[INFORMATION_SCHEMA.TABLES](https://dev.mysql.com/doc/refman/8.0/en/information-schema-tables-table.html)
and partition state from
[INFORMATION_SCHEMA.PARTITIONS](https://dev.mysql.com/doc/refman/8.0/en/information-schema-partitions-table.html).
See [InnoDB table metadata](https://dev.mysql.com/doc/refman/8.4/en/information-schema-innodb-tables-table.html),
[MySQL view security](https://dev.mysql.com/doc/refman/8.4/en/create-view.html),
and [MySQL table locks](https://dev.mysql.com/doc/refman/8.4/en/lock-tables.html).

Interrupted or unconfirmed cleanup retains the private lease journal entry across processes.
An administrator must review the exact quarantined slot before it is reused.
