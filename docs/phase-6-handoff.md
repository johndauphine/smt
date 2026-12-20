# Phase 6 handoff: hybrid AI migration product readiness

Phase 6 of the [hybrid AI migration plan](hybrid-ai-migration-plan.md#phase-6-product-readiness)
started on 20 December 2026. Decisions 11 through 13 are settled.
The executable verified all nine full CRM directions unattended with
inserts, direct updates and child-first deletes on all 15 tables. The
separate benchmark still covers additional cases.

Read it with these, which stay authoritative where they disagree with this
note:

- [CLAUDE.md](../CLAUDE.md) and [AGENTS.md](../AGENTS.md): branch, commit,
  review and scratch-execution rules.
- [Hybrid AI migration plan](hybrid-ai-migration-plan.md): the design,
  the owner's decision log (decisions 1 to 13) and the engineering
  standards.
- [Phase 5 handoff](phase-5-handoff.md): the lab kit, how live runs work,
  and lessons learned in phases 4 and 5.
- [Feature matrix](experimental-ai-feature-matrix.md): every measured
  result, including the live batches.

## 1. Where the work is

### Phases 0 to 5

| Phase | What it delivered | State |
|---|---|---|
| 0 | Owner decisions 1 to 6, policy amendment for hybrid scratch execution | Merged (#268, #269) |
| 1 | Verify any candidate; deterministic programs in scratch; `smt create --generation deterministic --verify` | Merged (#272) |
| 2 | Gap-collecting renderer mode | Merged (#274) |
| 3 | Fragment grammar, hybrid programs, fragment protocol, hybrid workflow and replay | Merged (#275, #276) |
| 4 | Gap-focused tests and the three gap gates; issues 260 and 261 | Merged (#277) |
| 5 | Qualification on reduced fixtures, CLI, transport and loopback lab | Merged (#278, `e706b17`) |

### Phase 6 checkpoint · 20 December 2026

- The [connected write batch](experimental-ai-feature-matrix.md#full-crm-hybrid-admission)
  passed on all nine first attempts with zero recoveries and zero failures.
  All 540 connected steps matched, including 135 rejected updates. The
  54 independent check rejections and 18 email controls matched too.
  Nine author calls and three translator calls sufficed. All nine replays
  matched and all nine bundles authenticated. The cross-engine reports
  retain limits on automatic timestamp refresh, collation and cascades.
- The [shared insert batch](experimental-ai-feature-matrix.md#full-crm-hybrid-admission)
  verified nine of nine directions on the first attempt with no recoveries
  or failures. All 63 model cases and 18 email controls matched. Each
  source had successful inserts on all 15 tables and each selection
  replayed exactly. The executable made nine test-author calls and three
  translator calls. The six cross-engine reports state their limitations.
- The earlier [full CRM hybrid batch](experimental-ai-feature-matrix.md#full-crm-hybrid-admission)
  used all 15 tables in every direction. The text fixes cleared the last
  catalog findings. That batch had three first-attempt
  insert passes, zero recoveries and six preflight blocks. All 21 model
  cases and six additional PostgreSQL email controls matched. All three
  selected programs replayed without model calls. The only translator
  call filled the MySQL order-item discount check.
- Renderer 26 handles the [shared insert domain](experimental-ai-feature-matrix.md#shared-insert-domain)
  approved for cross-engine scratch verification. Every cross-engine
  direction reached both catalog and behaviour checks. A separate
  scripted diagnostic exercised populated arrays, documents, binary
  fields, offset timestamps and numeric values on isolated engines.
  Keep the full CRM benchmark until its additional negative cases and
  mutation paths have equivalent coverage and retirement is approved.
- The ordinary deterministic CRM matrix passed all nine directions.
  Column checks covered criteria 1–6 across 176 columns. The separate
  boundary probe stored 0, 127, 128 and 255 on MySQL. These results
  establish no hybrid behavioural verdict.
- The preview-only restriction and the fixes in sections 5.1–5.4 are
  implemented on the phase 6 branch. The [stop-code reference](experimental-ai-stop-codes.md)
  covers provider failures and migration stages.

### What phase 5 measured, in one paragraph

Hybrid generation ran unattended through `smt create --generation hybrid`
on reduced copies of the CRM fixtures and three untuned public schemas
(Sakila on MySQL, Pagila on PostgreSQL, Northwind on SQL Server). With
OpenAI gpt-6.3-astra in both roles (translator and test author), 9 of 12
runs verified on the first attempt, with no automatic recoveries and no
test sets rejected. The CRM directions with a MySQL source each found one
gap, and the translator closed it in one call. Gap-free directions made
zero translator calls. Claude Opus 5.5 verified Pagila PostgreSQL→PostgreSQL
3 of 3 and exposed several SMT faults, all fixed before the OpenAI batch.
Three local models (gemma 4 26B and 31B, Muse Glimmer 1.5) wrote test sets
SMT rejects. The owner dropped the local-model requirement. Detail and caveats
are in the [feature matrix](experimental-ai-feature-matrix.md#live-batches-26-milestone-5).

**Caveats you must carry forward:**

- Phase 5 ran models only on **reduced** schemas. The full 15-table CRM
  has reached preflight only on the hybrid product path.
- The last phase 5 build has results for **4 of the 10** reduced directions
  that reach the test author. The Claude results come from earlier
  builds, so the two models were never compared on the same build.
- The phase 5 MySQL→MySQL build stopped on a privilege error (section 5.1).

## 2. What phase 6 must deliver

Update the product documentation, qualify the executable on all nine full
CRM directions and port the test-only coverage before retiring the harness.
Keep the review and merge gates in section 7.

## 3. Owner decisions

The [decision log](hybrid-ai-migration-plan.md#decision-log) records the
owner's choices on 20 December 2026.

- **11 (option B).** Switch `auto` to hybrid with configured roles now.
  Keep deterministic generation otherwise. Retain explicit `ai` for
  whole scripts, drafts and SQL files. The full CRM gate still applies
  to retiring the harness.
- **12 (options B and D).** Deprecate `--apply-suggested`, warn on
  preview, refuse it with `--apply` and remove it next major version.
  Hybrid has no deployment operation.
- **13.** Use the shared insert domain for cross-engine hybrid scratch
  qualification. Retain the limitations in the report and apply the
  ordinary rules outside that scope. The subsequent request for direct
  updates and deletes uses the [connected write scope](experimental-ai-feature-matrix.md#shared-write-domain).
  The lab's `--full-crm --all-writes` option requests all three operations
  for the entire batch without changing the original trust or config files.

## 4. Work items

### 4.1 Full CRM through the hybrid product path (prerequisite)

Both the insert-only and the connected write milestones passed. Keep
the following procedure for wider coverage and future qualification runs.

1. Use the [loopback lab admission sweep](../labs/loopback/README.md#full-crm-admission)
   after rebuilding the CLI. The existing native fixture configurations
   already cover all nine directions. Record catalog refusals separately
   from renderer gaps. Preserve the unreduced schemas.
2. Extend cross-engine handling for native types, case comparisons,
   collation, defaults, computed expressions and check predicates.
   Add refusal and behavioural regression tests for each increment.
   Preserve the privilege and grammar boundaries in section 7.
3. After admission, agree the live batch scope with the owner as described
   in section 7. Match the harness's behavioural coverage, including its
   update, delete and negative cases. An insert-only pass remains scoped.
4. Record every attempt, first-attempt passes, recoveries and failures
   separately, gap findings and verification reasons, calls by role and
   model-free replay results. Require all nine directions before retiring
   the test-only benchmark.

### 4.2 Retire the test-only CRM harness

Only after 4.1 passes and the owner agrees. CLAUDE.md names the full CRM
run as the acceptance gate, so retiring it changes a contract the owner
set. What to remove or rewrite:

| Item | Location |
|---|---|
| Harness tests (about 3,500 lines, build tag `smt_scratch_integration`) | `experimental/migration/full_crm_*_test.go` (autonomous, automation, behavior, contract, lab, model, parser, shape, write) |
| Make target | `Makefile` line 77, `test-ai-crm` (runs `TestAutonomousFullCRM`) |
| CI steps | `.github/workflows/ci.yml`, inside the required **Unit Tests** job: "Exercise autonomous CRM feedback and scoring offline" (runs `TestFullCRM(Automatic.*\|Contract\|Policy\|Shape\|Compare\|DefaultKinds\|Domains\|CheckBindings\|Rounding\|Values)`) and "Verify a skipped CRM run cannot pass". Remove only these steps, after their coverage is ported. The separate required **CRM Fixture Matrix** job is the deterministic renderer's fixture check, not this harness: keep it. Changing a required check needs the owner |
| Acceptance doc | `docs/live-acceptance.md`, "Full 15-table CRM acceptance" (around line 291), and any links to it |
| Agent guidance | `CLAUDE.md` ("Use a fresh full CRM run to establish autonomous results") and `AGENTS.md`; edit only with the owner's approval |
| Plan table | plan, "What is reused, changed and retired": mark retired |

Before deleting, list which harness tests have no product-path
equivalent: contract, policy and comparison tests may pin behaviour the
product path also needs. Port those to product-path tests first. The
CI-run subset above is a good list to check.

### 4.3 Documentation

The [operator guide](experimental-ai-migration.md#hybrid-generation),
[CLI reference](cli.md#experimental-ai-migration), [feature matrix](experimental-ai-feature-matrix.md#full-crm-hybrid-admission),
[stop-code reference](experimental-ai-stop-codes.md) and
[changelog](../CHANGELOG.md) reflect the phase 6 checkpoint. Update the
matrix after each measurable change in admission or verified coverage.

## 5. Findings from phase 5

### 5.1 MySQL builder privileges

MySQL error 1142 came from adding constraints with `ALTER TABLE`.
Hybrid now renders foreign keys and checks inline and creates parents
and their indexes before children. Cycles still fail before execution.
The [restricted builder probe](experimental-ai-feature-matrix.md#separate-deterministic-and-mysql-checks)
passed. The earlier reduced MySQL→MySQL model run has not been repeated.
The builder still has no `ALTER` privilege.

### 5.2 SQL Server `tinyint` range

Renderer version 23 and drift comparison share `driver.SQLServerTinyIntDDL`.
SQL Server `tinyint` renders as `TINYINT UNSIGNED` on MySQL and `SMALLINT`
on PostgreSQL. Signed MySQL `tinyint` still renders as `SMALLINT` on SQL
Server. The public canonical mapping is unchanged.

### 5.3 SQL Server cascade paths in sync

Live and snapshot sync check the managed graph before planning new foreign
keys. This includes unchanged relationships, tables awaiting removal and
new tables. Replaced keys have already been dropped at that point in the
plan. A snapshot cannot prove the state of unmanaged target objects.

### 5.4 Provider failure codes

The HTTP transports classify known billing, model access and context
errors [by role](experimental-ai-stop-codes.md#provider-failures). The
phase 5 evidence still reflects the older labels. Responses with an
unknown error shape fall back to the HTTP status classification.

### 5.5 Local models write test sets SMT rejects

- gemma 4 26B: 11 of 12 rejected (`expected_one_insert_per_table`,
  `duplicate_column`), 1 timeout at the old 180-second limit.
- gemma 4 31B: `invalid_action_or_scope`. Muse: `expected_one_insert_per_table`.
- **Owner's standing rule:** the fix for a misbehaving model is a
  different model, not per-model compensating code in SMT. Do not loosen
  the suite contract for these models. It is reasonable to improve the
  author prompt's statement of the insert-only rule if a strong model also
  trips on it (Claude did twice on CRM PostgreSQL→PostgreSQL).

### 5.6 Reviewer suggestions still open (non-blocking)

From phase 5 reviews, each small:

- `sync` after an upgrade can add a `CLUSTERED` index to an old SQL Server
  target whose primary key is already clustered. Guard on target state.
- Integration test for SQL Server primary-key storage
  (`PrimaryKeyNonClustered`, mssql reader `loadPrimaryKey`); unit tests
  for `convertProgramTable` with a clustered index and for a
  `programIndex` identity delta.
- Debug log on the `sql.ErrNoRows` fallback in `loadPrimaryKey`.
- Clustered index first in statement order (nit).
- The lab's `--openai-model` default is `gpt-5`; the recorded runs used
  `gpt-6.3-astra`.
- Earlier: arithmetic that overflows on one engine only; UPPER and LOWER
  on non-ASCII text compared structurally; equivalent checks that still
  compare as different (`bool` versus `= 1`, Boolean terms across
  engines, `a + b` versus `b + a`); `NULLS NOT DISTINCT` not read.

### 5.7 Open GitHub issues that touch this area

Check live state before acting. At handoff: #262 (connected tests and
`--source-ddl` scope), #263 (`FreezeNames` derived key names), #264
(design review), #270 (renderer drops identity seed, increment and
mode), #271 (renderer drops column collation), #273 (SQL Server
non-persisted computed column rendered NOT NULL). #270 and #271 explain
several reduced-schema removals. Fixing them widens what the full CRM
run can pass.

## 6. How to run things

### Checks before every commit

```bash
gofmt -l internal experimental cmd
```

```bash
go vet ./...
```

```bash
go test -short ./...
```

```bash
golangci-lint run
```

Rebuild the binary before any lab sweep: `make build`. A stale `./smt`
caused an attestation failure in phase 5.

### The lab

The loopback lab kit lives in `labs/loopback` (`smtlab.py` and its
README). It is development-only and never for real servers. Commands:
`up`, `provision`, `reduce`, `trust`, `sweep`, `status`, `down`.
Rebuild order: `down`, `up`, `provision`, `reduce`, `trust`
(`provision` refuses while `manifest.json` exists; `down` keeps
passwords, TLS material and evidence).

- `trust --translator <alias> --test-author <alias>` chooses the roles.
  Aliases: `local-migration`, `claude-migration`, `openai-migration`.
  `--claude-model`, `--openai-model` and `--local-timeout` (1 to 1800
  seconds) set the models and the local wait.
- `sweep --only <names separated by spaces> --repeat N --label L
  --allow-remote` writes evidence under `~/.smt-lab/evidence/L/`. Each
  run has its attempts under `<run>/<n>/` (`out.txt`, the run's
  `ai/bundle.json`) and the batch writes `summary.json` with
  `returncode`, `verdict`, `stopped`, `gaps_found`, `gaps_verified`,
  `gaps_unverified` and `translator_calls` per run. `--only` names are
  separated by spaces, not commas.
- Cloud keys are read from `ANTHROPIC_API_KEY` and `OPENAI_API_KEY` at
  call time. The owner keeps them in mode-600 files under `~/.smt-lab/`.
  Pass a key only to a single command, for example
  `OPENAI_API_KEY="$(cat ~/.smt-lab/openai.key)" python3 labs/loopback/smtlab.py sweep …`.
  Never print it or write it anywhere. Do not read the owner's
  `~/.secrets/smt-config.yaml`.
- Long sweeps may outlive a 30-minute command limit; split batches.

### Reading a failed run

`bundle.json` → `Report.Attempts[0].Build.Detail` and `.Script` hold the
failing statement and the database's message; `verdict` and `stopped` in
`summary.json` name the stage. `blocked` with a suite code
(`expected_one_insert_per_table`, `invalid_action_or_scope`,
`duplicate_column`, `source_setup_rejected`) is the test author's suite
being refused; `target_build_rejected` or `candidate_not_verified` with a
database error points to the candidate or the target. Check the
[provider stop codes](experimental-ai-stop-codes.md#provider-failures)
before diagnosing translation quality.

## 7. Rules that govern the work

- **Unattended rule.** SMT runs unattended after configuration. Report
  first-attempt passes, automatic recoveries and failures separately.
  Preserve failed attempts. Edited SQL, hand-picked responses or retried
  individual directions are assisted diagnostics, not results.
- **Consent per live batch.** Before every cloud batch, tell the owner
  the directions, model, repeats and expected number of model calls, and
  wait for a go-ahead. Only source DDL is sent, never data.
- **Scratch only.** AI migration has no deployment connection or apply
  operation (decision 5). The scratch policy in CLAUDE.md is binding.
- **Deterministic first.** Executable DDL outside gaps comes from the
  deterministic renderer. Do not make the renderer depend on a model.
- **Owner approval required** for: widening any allowlist, grant or
  privilege check; changing a required CI check; editing CLAUDE.md or
  AGENTS.md; any decision in the plan's decision log; merging.
- **Independent review** after each milestone and of every substantive
  change after an approval. The reviewer only reviews: changes nothing,
  pushes nothing, reads no secrets.
- **Public repository.** Keep wording neutral in docs and commits. Do not
  rewrite or force-push published history. No model identifiers in commit
  messages or PR text. No personal details of the owner.
- **Owner preferences.** Plain, short answers. In code: thorough doc
  comments, file header comments, logging through `internal/logging` at
  debug level, no print statements.
- **Renderer changes** bump `RendererVersion` (`internal/ddl`) when output
  can change, and re-run `testdata/crm/verify_columns.sh`. Counts alone
  are not evidence.
- **Engineering standards** (plan): engine-specific behaviour behind one
  adapter per engine, no new `engine == "..."` branches in shared code,
  every exported symbol documented, a fixed safe error code for every
  stop.

## 8. Lessons from phase 5

- Most live failures were SMT faults, not model faults. Before blaming a
  model, read the failing statement and the database message in
  `bundle.json`.
- Owner equivalence decisions settled real false differences: a unique
  constraint equals a unique index; identity mode is not compared between
  SQL Server and PostgreSQL; cross-engine widening is accepted when the
  target holds every source value. Don't relitigate them, and record new
  ones in the decision log.
- A check that runs on `o.tables` in the orchestrator may see no foreign
  keys: the legacy profile loads keys only in the FK phase, into copies.
  The reviewer caught this. Test at the orchestrator level, not only the
  driver function.
- Older builds could report billing exhaustion as a policy stop. Check
  the provider account before debugging.
- The owner's goal is to test SMT, not model quality. Use the strongest
  available cloud model in both roles.
