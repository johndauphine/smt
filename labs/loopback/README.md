# Loopback scratch-lab kit (development only)

`smtlab.py` stands up six local database servers that satisfy the
experimental AI migration's scratch rules, so hybrid and AI generation can
be measured on a developer machine. It is a qualification aid for phase 5
of the [hybrid AI migration plan](../../docs/hybrid-ai-migration-plan.md),
not a product feature.

> **Never point this kit at a real server.** Every port binds to
> `127.0.0.1`, every connection is a `docker compose exec` into this
> project's own containers, and the generated passwords, TLS keys and
> trust files under `$SMTLAB_HOME` (default `~/.smt-lab`, mode 0700) are
> lab-only. The kit writes its own SMT provider file and never reads your
> secrets file.

## Requirements

Docker with Compose, Python 3.11+ (standard library only), `openssl` and
`curl`. SQL Server runs as `linux/amd64`, so Apple silicon uses emulation.
Build `./smt` first with `make build`.

## Servers

| Service | Port | Image | Role |
|---|---|---|---|
| `pg-meta` | 55432 | `postgres:16-alpine` | PostgreSQL source fixtures |
| `pg-lab` | 55433 | `postgres:16-alpine` | PostgreSQL scratch slots |
| `mysql-meta` | 53306 | `mysql:8.4` | MySQL source fixtures |
| `mysql-lab` | 53307 | `mysql:8.4` | MySQL scratch slots |
| `mssql-meta` | 51433 | `mcr.microsoft.com/mssql/server:2022-latest` | SQL Server source fixtures |
| `mssql-lab` | 51434 | `mcr.microsoft.com/mssql/server:2022-latest` | SQL Server scratch slots |

Each server requires TLS from a private CA. SMT pins each leaf's SPKI
SHA-256. Each lab server holds two slots, `srcslot` and `tgtslot`, with
the builder and writer principals, the `smt_guard` marker and, on MySQL,
the administrator identity view that
[live acceptance](../../docs/live-acceptance.md#experimental-ai-scratch-acceptance)
describes. MySQL checks `PROCESS` against the invoker when a view reads
`INNODB_TABLES` directly, so each MySQL view reads a fixed definer
function, as that page prescribes. `provision` records both definitions
and the function's grants in `manifest.json`; `status` and `sweep` refuse
to go on if either object changed or the function can be executed by
anyone but the view definer.

## Fixtures

| Fixture | Engine | Source | License |
|---|---|---|---|
| CRM | all three | `testdata/crm` in this repository | this repository's license |
| Pagila | PostgreSQL | `devrimgunduz/pagila` at commit `23f7fe7`, SHA-256 pinned | PostgreSQL License |
| Sakila | MySQL | `downloads.mysql.com/docs/sakila-db.tar.gz` (`sakila-schema.sql`), SHA-256 pinned | BSD |
| Northwind | SQL Server | `microsoft/sql-server-samples` at commit `f0c567a` (`instnwnd.sql`), SHA-256 pinned | MIT |

Pagila is pinned before its PostgreSQL 18 changes. The downloads are
verified against their pinned SHA-256 before loading. Only schema DDL
reaches SMT; the sample rows stay on the metadata servers.

## Commands

```bash
labs/loopback/smtlab.py up
```

```bash
labs/loopback/smtlab.py provision
```

```bash
labs/loopback/smtlab.py trust --translator local-migration --test-author local-migration
```

```bash
labs/loopback/smtlab.py sweep --label my-sweep --repeat 3
```

```bash
labs/loopback/smtlab.py down
```

`trust` writes one `lab-trust.json` and `migration.yaml` per run
(`<fixture>-<source>-<target>`, 18 before reduced copies) and the provider
file `smt-secrets.yaml`. Its three aliases are `local-migration` (LM Studio
on `127.0.0.1:1234`), `claude-migration` (Anthropic) and `openai-migration`
(OpenAI).

`sweep` runs `smt create --generation hybrid` once per run and attempt.
For generated lab configurations, `--max-test-repairs 2` gives SMT up to
two extra author calls for format and catalog findings before freezing.
The same budget applies to every direction. The kit prepares temporary
private copies of the configurations before starting and leaves the
originals and trust files in place. The summary records the override.
Without this option the configured budget applies. The separate
source-based repair is still limited to one call.
Each attempt keeps its own data directory and transcript under
`evidence/<label>/<run>/<attempt>`, so failed attempts are preserved. The
sweep records SMT's own report fields in `summary.json`: verdict, stop
code, catalog gaps by reason, gaps found, verified and unverified, and
translator calls. It never retries, edits or selects anything itself. A
sweep over runs whose roles name `claude-migration` or `openai-migration`
sends source DDL (no data) to Anthropic or OpenAI and refuses to start
without `--allow-remote`. SMT reads their keys from `ANTHROPIC_API_KEY`
and `OPENAI_API_KEY` at call time; `trust --claude-model` and
`--openai-model` choose the models. The recorded milestone 5 runs used
`--openai-model gpt-6.3-astra`; the kit's default is `gpt-5`.

`trust --local-timeout` sets how long SMT waits for one local model
request: up to 1800 seconds, the default. Cloud requests keep SMT's
three-minute bound. A run can make several model calls (test author,
translator, repairs and corrections), so with a slow local model one run,
and a sweep, can take far longer than with a cloud model.

## Full CRM admission

After provisioning, run `trust` and rebuild the CLI. Use a fresh label
for every sweep.

```bash
make build
labs/loopback/smtlab.py sweep --full-crm --admission-only --label crm-admission-01
```

`--full-crm` selects exactly nine native CRM configurations. It refuses
missing configuration or trust files and cannot be combined with `--only`.
Check that each report lists 15 tables. The kit defaults to inserts.
Add `--all-writes` to require inserts, updates and deletes on every table.
The kit prepares private, temporary copies of the nine generated configs
before launching SMT. The original configs and trust files stay unchanged.
A missing, duplicated or modified operation list stops the sweep.

```bash
labs/loopback/smtlab.py sweep --full-crm --all-writes --max-test-repairs 2 --admission-only --label crm-writes-admission-01
```

After checking admission and obtaining consent for the live batch, use
a new label and replace `--admission-only` with `--allow-remote` for remote
model routes. The default is one invocation per pair. SMT owns all repairs,
selection and replay. For an all-write sweep, check `required`, `untested`
and `source_coverage` in the summary against each verdict. A complete
operation list alone cannot establish a match. See the
[scope limits](../../docs/experimental-ai-feature-matrix.md#shared-write-domain).

`--admission-only` points all three provider aliases at a reserved,
non-listening loopback socket and excludes provider keys from the child
environment. It cannot be combined with `--allow-remote`. SMT still
inspects live metadata and checks the labs. A schema reaching the first
model request will stop there. A completed sweep means the kit recorded
the attempts. Read `summary.json` for each verdict, stop, table count,
`test_calls` and `ddl_calls`. Missing report fields mean unknown coverage.
Never count an admission sweep as verified behaviour.

## Reduced fixtures

```bash
labs/loopback/smtlab.py reduce
```

```bash
labs/loopback/smtlab.py trust
```

```bash
labs/loopback/smtlab.py sweep --only crm-reduced- pagila-reduced- sakila-reduced- northwind-reduced- --label my-reduced-sweep
```

SMT admits a source only when its whole catalog is in the hybrid scope.
`reduce` (`smtlab_reduce.py`) loads each fixture again into
`<database>_reduced` on the same metadata server. It then removes what
SMT itself refuses, round by round, until the same-engine direction
reaches the test author.

**What the kit acts on.** It reads SMT's `Catalog gap` lines. At
`--verbosity debug` it also reads three refusals SMT reports only in its
log: hybrid admission, the model description and the hybrid skeleton
render.

**What it changes, mildest first:**

- drop a default or an identity property;
- re-enable an untrusted SQL Server constraint `WITH CHECK`;
- rename a MySQL index that shares a foreign key's name;
- otherwise drop the trigger, constraint, index, column, foreign key on
  a cycle, or table.

**No models are called.** The gap-check runs point every model role at a
closed loopback port, so no schema leaves the machine.

**Every change is logged** with its round and SMT's reason in
`reduced/<name>-<engine>.json`. The reduced copies get their own runs
(`<fixture>-reduced-<source>-<target>`) after `trust`.
