# Phase 5 handoff: hybrid AI migration qualification

This note hands the rest of phase 5 of the
[hybrid AI migration plan](hybrid-ai-migration-plan.md#phase-5-qualify) to
a new implementer. It records where the work stands on 19 December 2026,
what is left, and the rules that govern it. Read it with
[CLAUDE.md](../CLAUDE.md) and [AGENTS.md](../AGENTS.md), which stay
authoritative.

## Where the work is

- **Branch:** `claude/stoic-cray-q6kf9o`. All phase 5 work goes on this
  branch and ships as **one pull request for the whole phase**. No phase 5
  PR is open yet.
- **Last commit:** `8b1d32e`. The branch is pushed. `gofmt`, `go vet`,
  `go test -short ./...` and `golangci-lint run` were clean at that commit.
- **Phases 0 to 4** are merged to `main` (PRs #268, #269, #272, #274,
  #275, #276, #277).

| Milestone | Scope | Status |
|---|---|---|
| M1 | `smt create --generation hybrid` in the experimental CLI | Done, reviewed |
| M2 | Anthropic Messages transport for the migration HTTP model | Done, reviewed |
| M3 | Loopback lab kit, public schema fixtures, sweep runner, admission baseline | Done, reviewed |
| M4 | Widen the hybrid compiler and admission scope, then re-measure | **Next, not started** |
| M5 | Live model runs and the per-direction feature matrix | After M4 |

Phase 5 is done when the
[feature matrix](experimental-ai-feature-matrix.md) records, per
direction: gaps found, gaps verified, gaps unverified with reasons, and
translator calls. That needs runs with at least two models, one of them
local, several times each.

## What M3 found

The [admission baseline](experimental-ai-feature-matrix.md#hybrid-admission-on-untuned-schemas)
admitted **0 of 18** untuned directions. CRM from each engine, Pagila,
Sakila and Northwind, each to all three targets, all stopped at preflight
with `catalog_outside_hybrid_scope`, before any model call. The owner
decided to **publish the 0% baseline and then widen the scope** (M4)
before live model runs.

Catalog gap reasons, from the M3 sweep:

| Source | Type or collation scope | Non-numeric defaults | Other |
|---|---|---|---|
| CRM, PostgreSQL | 107 | 46 | 3 computed |
| CRM, MySQL | 94 | 29 | 20 column features, 13 identity, 6 other |
| CRM, SQL Server | 113 | 28 | 2 computed |
| Pagila | 99 | 86 | 56 non-plain tables, 56 inheritance, 15 triggers, 2 other |
| Sakila | 43 | 16 | 15 column features, 13 identity, 2 index |
| Northwind | 68 | 0 | 16 constraint or index state |

M3 also fixed SQL Server 2022 metadata readers. SQL Server reports
granular read-only permissions as implied by `VIEW DEFINITION`,
`VIEW ANY DEFINITION` and `VIEW DATABASE STATE`. The metadata read-only
check (`mssqlMetadataPrivileges` in
`experimental/migration/native_source.go`) now accepts those
permissions. The scratch check (`mssqlScratchPrivileges`) is
deliberately unchanged.

## M4: widen the hybrid scope

Goal: make ordinary columns admissible so that untuned schemas reach the
translator and test author. The two biggest buckets are types or
collations outside the compiler scope and non-numeric defaults. Start
there.

Where the scope lives:

- `experimental/migration/typed_value.go`, `columnTypedShape`: the
  compiler's typed value scope. Today it covers:
  - numerics;
  - PostgreSQL text and varchar only with an explicit `pg_catalog."C"`
    collation;
  - SQL Server `nvarchar(max)` with a BIN2 collation, and `varbinary(max)`;
  - MySQL `longtext` with `utf8mb4_0900_bin`, and `longblob`;
  - `date`, local timestamp and `time`.
- `experimental/migration/catalog.go`, `assessFacts`: emits the catalog
  gaps (`type_or_collation_outside_compiler_scope`,
  `default_expression_outside_numeric_scope` and the rest).
- `experimental/migration/hybrid_program.go`, `hybridAdmission`: admits a
  non-numeric default only on plain numeric columns.

Candidate additions, in rough order of payoff:

1. Bounded `varchar`/`nvarchar`/`char` with the database default
   collation. This needs a collation-aware comparison and test-value
   policy. Generated test values must compare identically on source and
   target.
2. `timestamptz` and `datetimeoffset`, with an explicit time zone
   normalization rule for test values.
3. `uuid` and `uniqueidentifier` (and `char(36)`/`binary(16)` targets).
4. Clock, UUID-generator and string-literal defaults as hybrid gap sites,
   so the translator writes those fragments instead of the run stopping.

Rules for M4:

- The deterministic renderer stays authoritative. Every byte outside a gap
  site comes from it. See the [scratch policy](../CLAUDE.md#experimental-ai-scratch-execution).
- Fail closed. A column the compiler cannot type and compare stays a
  catalog gap.
- Add hermetic unit tests for every new shape and default class, on all
  three engines.
- Re-run the sweep, record the new admission rate next to the baseline,
  and keep the baseline row.

Optional nits left by the M3 review, cheap to fold in:

- `labs/loopback/smtlab.py`, `mysql_identity_audit`: the grant audit reads
  only `mysql.procs_priv`. Also check `mysql.db` (`Execute_priv` on
  `smtguard`) and `mysql.user` (global `Execute_priv`), excluding the
  administrator accounts.
- `experimental/migration/mssql_privileges_test.go`: re-wrap the
  mid-sentence line break in the first test's doc comment.

## M5: live model runs

- Models chosen by the owner: one local (LM Studio on `127.0.0.1:1234`)
  and one cloud model. The kit's provider file names `local-migration`
  and `claude-migration`. To use OpenAI instead, add an entry with
  `provider: openai` (SMT's OpenAI Responses transport), an explicit
  `model`, and `api_key: ${env:OPENAI_API_KEY}`. Then point the roles at
  it with `smtlab.py trust --translator <alias> --test-author <alias>`.
- **Consent:** the owner authorizes each live batch. Before each batch,
  state the directions, models, repeats and the expected number of model
  calls, and wait for a go-ahead. Only source DDL (no data) is sent.
  `sweep` refuses cloud runs without `--allow-remote`, and adds SMT's own
  `--allow-cloud` per invocation.
- **Unattended rule:** SMT runs unattended after configuration. Report
  first-attempt passes, automatic recoveries and failures separately.
  Preserve failed attempts (the sweep keeps each one under
  `evidence/<label>/<run>/<attempt>`). Edited SQL, hand-picked responses
  or retried individual directions count as assisted diagnostics, not
  autonomous results.
- Record the per-direction results in the feature matrix, then open the
  phase 5 PR.

## The loopback lab

The kit is in [labs/loopback](../labs/loopback/README.md). It needs Docker
with Compose, Python 3.11+, `openssl` and `curl`. It is development-only:
loopback ports, generated secrets under `~/.smt-lab` (mode 0700), and
it never touches a real server or reads your SMT secrets file.

```bash
make build
```

```bash
python3 labs/loopback/smtlab.py up
```

```bash
python3 labs/loopback/smtlab.py provision
```

```bash
python3 labs/loopback/smtlab.py trust
```

```bash
python3 labs/loopback/smtlab.py status
```

```bash
python3 labs/loopback/smtlab.py sweep --label my-sweep
```

```bash
python3 labs/loopback/smtlab.py down
```

- `trust` writes 18 runs (`<fixture>-<source>-<target>`) under
  `~/.smt-lab/runs` and the provider file `~/.smt-lab/smt-secrets.yaml`.
  Both roles default to `local-migration`.
- `sweep` writes `summary.json` with SMT's own report fields per attempt.
  `--only <prefix>` limits runs and `--repeat N` repeats them.
- `provision` refuses a provisioned lab; run `down` then `up` for a fresh
  one. TLS material and passwords survive `down`.
- SMT deliberately hides adapter error text (`scratch attestation failed`,
  `catalog_unavailable`). To diagnose, write a temporary, untracked test
  in `cmd/smt` that calls `readOperatorLabs`, `labsRuntime` and
  `Attest`, or the metadata `ReadCatalog`, and logs the error. Delete it
  afterwards.

## Working rules

- **Review:** after each milestone, an independent reviewer checks the
  work. Fix blocking and should-fix findings, then get a re-review of any
  substantive change made after an approval.
- **Merge** needs the owner's explicit go-ahead, reviewer approval of the
  current candidate, and green required checks (Unit Tests, Race Tests,
  Lint, Build CLI, CRM Fixture Matrix). The standing commit preference does
  not authorize pushing to `main`, merging or releasing, except
  documentation-only pushes to `main` as the agent guide describes.
- **Security changes:** widening any allowlist or privilege check needs
  the owner's explicit approval.
- **Threat model:** SMT is meant for trusted sources inside a corporate
  network. Keep documentation wording neutral.
- **Commits** carry no model identifiers. Leave branch history as it is;
  do not rewrite or force-push.
- **Phase 6** (product readiness) follows phase 5. The owner will decide
  what `auto` selects and the fate of `--apply-suggested` on phase 5's
  evidence.

## Checkpoint: booleans committed, review pending

- Increment B (typed defaults) is approved, including fix 4cdc39e.
- Booleans is committed as 5a9bc79. Its independent review was stopped
  before it finished: start the next session by re-running that review,
  diffing 4cdc39e..5a9bc79.
- Sweep `increment-booleans`: 0/18 admitted; the gap counts are in the
  feature matrix.
- Next: increment C (offset timestamps), then optionally D (UUIDs), then M5
  live runs. Each live batch needs the owner's go-ahead.
