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
database nor a model. Native acceptance remains an explicit separate gate. They cover the parser, native error attribution, exact
candidate statement bytes and typed parameters, identity reset, denied slots
and privileges, cancellation and cleanup quarantine.

The opt-in `smt_scratch_integration` suite takes a private, explicitly named
synthetic JSON manifest through `SMT_AI_SCRATCH_ACCEPTANCE_MANIFEST`. It
refuses non-loopback addresses and never loads legacy profiles or secrets.
Each entry carries `Name`, `Options` using `NativeScratchOptions` with synthetic
credentials, `JournalDir`, `Identity`, `Script` and optional
`TargetOverrides`. The suite uses pre-provisioned disposable labs and recorded
SQL. It consumes no model credits and provisions no databases.

Each slot uses a dedicated database and pre-created namespace owned by the
administrator, a read-only `lab_slot` marker in the separate administrator
schema, verified TLS with an independent CA and server key pin, and distinct
construction and test principals. The fixed marker table is
`smt_guard.lab_slot` on PostgreSQL and SQL Server, or
`smtguard.lab_slot` on MySQL. It provides one `namespace` and 64-digit hex
`marker` row per authorized namespace. The manifest records the SHA-256 of the
marker, server/database/namespace identities, actual principal names, TLS
route, and disallowed resources. Administrator provisioning and removal are
outside the integration suite.

The numeric subset supports bounded integer and decimal declarations, simple
numeric defaults and checks, named keys, local foreign keys, and ordinary
indexes. Cross-table foreign-key cycles, MySQL auto-increment without a
verified original seed, arbitrary expressions, routines, and triggers are
outside this acceptance scope. Native MySQL rehearsal is withheld entirely
until cleanup can prove table ownership after replacement. Interrupted or
unconfirmed cleanup retains the private lease journal entry across processes.
An administrator must review the exact quarantined slot before it is reused.
