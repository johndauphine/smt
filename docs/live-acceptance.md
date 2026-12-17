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

### Full 15-table CRM acceptance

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
tables. Supply
`SMT_AI_OPENAI_ACCEPTANCE_MODEL` and `SMT_AI_OPENAI_ACCEPTANCE_KEY` through
the process environment. Generation spends credits. The first invocation
requests nine independent test suites. The second requests nine translations.
Preserve the first generation log and response hashes before starting the
second call. No candidate or database observation goes to the test author.

```sh
set -eu
umask 077
export CRM_DIR="$(mktemp -d)"
run_crm_gate() {
  GOWORK=off go test -tags smt_scratch_integration -count=1 -parallel=3 \
    -timeout=40m -v ./experimental/migration -run "$1"
}
SMT_AI_FULL_CRM_ROLE=test_author SMT_AI_FULL_CRM_GENERATE="$CRM_DIR/suites" \
  run_crm_gate '^TestGenerateFullCRM$' > "$CRM_DIR/suites.log"
SMT_AI_FULL_CRM_ROLE=translator SMT_AI_FULL_CRM_GENERATE="$CRM_DIR/ddls" \
  run_crm_gate '^TestGenerateFullCRM$' > "$CRM_DIR/ddls.log"
unset SMT_AI_OPENAI_ACCEPTANCE_KEY
```

Review the supplied model, reported model, roles and hashes in the logs.
The following example creates a private input file from those hashes.
Record its output digest independently. To investigate a failed translation,
save the failed response, request a fresh complete script in a new directory
and update only that direction's DDL pin from the new log. Keep the suite
and its hash unchanged. Never edit the SQL.

```sh
export SMT_AI_FULL_CRM_INPUT="$CRM_DIR/input.json"
python3 - <<'PY'
from hashlib import sha256
import itertools, json, os, pathlib, re
root = pathlib.Path(os.environ["CRM_DIR"]).resolve()
index = {}
for a, b in itertools.product(("mssql", "postgres", "mysql"), repeat=2):
    cell = a + "_to_" + b
    entry = index[cell] = {}
    for key, role, folder in [("Suite", "test_author", "suites"),
                              ("DDL", "translator", "ddls")]:
        log = (root / (folder + ".log")).read_text()
        path = root / folder / (cell + ".json")
        digest = sha256(path.read_bytes()).hexdigest()
        if not re.search(r"CRM " + cell + " " + role +
                         r" .*finish=completed .*digest=" + digest, log):
            raise ValueError(cell + " " + role)
        entry[key] = dict(Path=str(path), Digest=digest)
file = pathlib.Path(os.environ["SMT_AI_FULL_CRM_INPUT"])
with file.open("x") as out:
    json.dump(index, out, indent=2)
print(sha256(file.read_bytes()).hexdigest())
PY
```

Export the independently recorded digest as `SMT_AI_FULL_CRM_SHA256` and
set `SMT_AI_SCRATCH_ACCEPTANCE_MANIFEST` to the private nine-pair manifest.
Use separate output directories. Confirm that each gate lists all nine
directions and that no selected test skipped. Keep all outputs private.

```sh
run_crm_gate '^TestFullCRM(Policy|Shape|DefaultKinds|Domains|CheckBindings|Contract|Values|Rounding|Compare|Validate)$'
SMT_AI_FULL_CRM_RESULTS="$CRM_DIR/catalogs" run_crm_gate '^TestFullCRMBuild$'
SMT_AI_FULL_CRM_RESULTS="$CRM_DIR/observations" run_crm_gate '^TestFullCRMBehavior$'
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
Give the builder `SELECT, CREATE, DROP, REFERENCES, LOCK TABLES` on the scratch
database and the writer `SELECT, INSERT, UPDATE, DELETE` there. Keep global
`PROCESS` on the separately administered definer. No peer principal or
administrator session may write or rebuild tables while SMT owns the slot.

MySQL 8.0 can check `PROCESS` against the invoker when the view reads
`INNODB_TABLES` directly. For that server, the slot-filtered definer view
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
