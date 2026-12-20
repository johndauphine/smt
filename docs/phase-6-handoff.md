# Phase 6 handoff: hybrid AI migration product readiness

This note hands phase 6 of the
[hybrid AI migration plan](hybrid-ai-migration-plan.md#phase-6-product-readiness)
to a new implementer who has none of the earlier conversation. It records
where the work stands on 20 December 2026, what phase 6 has to do, the
evidence the owner's two pending decisions rest on, every known problem
with its cause and proposed fix, and the rules that govern the work.

Read it with these, which stay authoritative where they disagree with this
note:

- [CLAUDE.md](../CLAUDE.md) and [AGENTS.md](../AGENTS.md): branch, commit,
  review and scratch-execution rules.
- [Hybrid AI migration plan](hybrid-ai-migration-plan.md): the design,
  the owner's decision log (decisions 1 to 10) and the engineering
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
| 5 | Qualification: CLI hybrid path, Anthropic transport, loopback lab kit, widened scope, live runs | **PR #278 open, green CI, reviewer-approved, not merged** |

### Phase 5 pull request (do this first)

- PR: `johndauphine/smt#278`, branch `claude/stoic-cray-q6kf9o`, base
  `main`.
- All five required checks passed (Unit Tests, Race Tests, Lint, Build
  CLI, CRM Fixture Matrix). The independent reviewer approved every
  commit, the last ones being a037e17 (cascade-path refusal) and 4968e0f
  (lab timeout validator and tests).
- **It is not merged.** Merging needs the owner's explicit go-ahead in
  their own words, plus green checks on the current head and reviewer
  approval of the current candidate. If you add commits, re-run checks and
  get substantive changes re-reviewed.
- Start phase 6 on a fresh topic branch from `main` **after** #278 merges
  (CLAUDE.md asks for `codex/` by default, for example
  `codex/hybrid-phase-6`). Documentation-only commits may go straight to
  `main`, under the rules in AGENTS.md.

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

- Only **reduced** schemas were run, never the full 15-table CRM through
  the hybrid product path.
- The current build has results for **4 of the 10** reduced directions
  that reach the test author. The Claude results come from earlier
  builds, so the two models were never compared on the same build.
- MySQL→MySQL is deferred (section 5.1).

## 2. What phase 6 must deliver

From the plan:

1. Update the operator guide, feature matrix, CLI reference and changelog.
2. Retire the test-only CRM harness.
3. Revisit what `auto` selects (decision 3) and the fate of
   `--apply-suggested` (decision 4). **Both are the owner's decisions on
   phase 5's evidence.** Present the options and a recommendation, and
   wait for an answer. Do not implement either before the owner chooses.

Phase 6 is done when all three are complete, the owner has decided 3 and 4,
and the changes are merged through a reviewed PR with green checks.

Recommended order:

1. Merge #278 (owner go-ahead).
2. Ask the owner the two decisions (section 3). Meanwhile fix the
   independent defects in section 5 that do not depend on them.
3. Run the full CRM through the hybrid product path (section 4.1). The
   harness retirement and probably the `auto` decision depend on it.
4. Implement the decisions, retire the harness, update the docs.
5. One phase 6 PR, independent review, owner go-ahead to merge.

## 3. Owner decisions to ask for

Ask each as a standalone question, with the evidence below. Record the
answer in the plan's decision log as decision 11 and 12, dated, in the
same style as decisions 7 to 10.

### 3.1 What `--generation auto` selects (decision 3, deferred)

**Today.** `experimental/migration/selection.go`, `ResolveSelection`:
`auto` (or no flag) selects `Deterministic`, unless migration roles are
configured (`Selection.Configured`, a well-formed `ai_migration` block or
two caller-supplied roles), in which case it selects `AI`, the
whole-script research mode. `auto` never selects `Hybrid`.
`internal/config/config.go` (around line 919) accepts `auto`, `ai`,
`deterministic` and `hybrid` for `schema_generation.mode`. The CLI
reference (`docs/cli.md`, around line 209) documents the same.

**Options.**

| Option | What `auto` does when roles are configured | For | Against |
|---|---|---|---|
| A | Keep `AI` (no change) | No behaviour change | Keeps the mode that sends whole scripts and needs the model to author everything, which phase 5 was built to replace |
| B | Select `Hybrid` | Deterministic bytes everywhere outside gaps; zero translator calls when there are no gaps; 9 of 12 first-attempt passes | Evidence covers reduced schemas and 4 directions only; full CRM never ran through hybrid |
| C | Select `Hybrid` only after a full-CRM hybrid run passes (section 4.1), keep A until then | Ties the default to the plan's own acceptance contract | One more live batch (cost, owner go-ahead) |
| D | Select `Deterministic` always; AI modes only by explicit flag | Safest default; no model call without an explicit request | Configured roles no longer opt in, which changes documented behaviour |

**Recommendation:** C. Change `auto` to hybrid only after the full CRM
passes through `smt create --generation hybrid`, and keep `ai` as an
explicit research mode, as decision 3 already says. If the owner chooses B
or C, the implementation is the `mode = AI` branch in `ResolveSelection`,
its tests, `docs/cli.md`, the operator guide and a CHANGELOG entry under
Changed. Check `docs/v1-compatibility.md` first: `auto` behaviour may be
part of the frozen CLI contract (issue cluster #144). Then follow its rules
for a behaviour change.

### 3.2 The fate of `--apply-suggested` (decision 4, deferred)

**Today.** `cmd/smt/run.go` line 49 defines the flag: "On a
single-expression render failure, splice the AI-translated fix into the
plan and continue instead of aborting". The fix is unverified AI output in
a plan that `--apply` can execute against a real target. It is already
refused with opt-in fidelity profiles (`run.go` line 66) and with
`--draft-only` (`cmd/smt/ai_create.go` line 47). It is the one path where
unverified model text can reach a non-scratch database.

**Options.**

| Option | Effect |
|---|---|
| A | Keep unchanged |
| B | Deprecate: keep working, print a warning pointing to `--generation hybrid`; remove at the next major version |
| C | Remove now |
| D | Restrict: refuse it together with `--apply`, so suggestions only reach a written plan for human review |

**Recommendation:** B now, with D's restriction if the owner wants to
close the unverified-to-production path immediately. Hybrid generation is
the verified alternative decision 4 waited for, but it only verifies in
scratch and has no apply operation (decision 5). Check
`docs/v1-compatibility.md` and the CLI-surface freeze before removing a
flag (C). Whatever is chosen, update `docs/cli.md`, the operator guide and
the CHANGELOG.

## 4. Work items

### 4.1 Full CRM through the hybrid product path (prerequisite)

**Why.** The plan retires the harness "once the product path passes the
same fixtures" (plan, "What is reused, changed and retired"). CLAUDE.md
also says autonomous results come from a fresh full CRM run. Phase 5 ran
only reduced CRM copies, so this precondition is **not met yet**.

**What to do.**

1. With the lab up (phase 5 handoff, "The loopback lab"), add sweep
   entries for the **unreduced** CRM in all directions the hybrid path
   admits. `smtlab.py` builds runs from its fixture table. Add full-CRM
   runs alongside the `*-reduced-*` ones rather than replacing them.
2. Run `smt create --generation hybrid` once without models to list the
   directions that stop at admission and their reasons. That costs nothing.
   The reduced-schema logs in `smtlab.py reduce` show what the full schema
   will hit: about 26 to 54 columns per engine, PostgreSQL checks outside
   the fragment grammar, MySQL identities without seed and increment, and
   so on (feature matrix, "Reduced schemas").
3. Decide with the owner what "passes the same fixtures" means when some
   full-CRM objects are refused by design. The honest options are to widen
   the scope until they pass, or to accept a documented subset. The
   harness exercises all 15 tables in 9 pairs.
4. Get the owner's go-ahead for the live batch, stating directions, model,
   repeats and expected number of calls (one test-author call per run plus
   one translator call per run with gaps, plus up to `MaxTestRepairs` + 2
   author calls in total).
5. Record results in the feature matrix in the same format as the live
   batches: first-attempt passes, automatic recoveries and failures
   separately; gaps found, verified and unverified with reasons;
   translator calls.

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

- **Operator guide** (`docs/experimental-ai-migration.md`): its "Hybrid
  generation" section (around line 166) should cover running hybrid
  end to end, the scope and refusals (section 5 below), the 30-minute
  limit for loopback models versus 3 minutes for cloud, the cascade-path
  refusal on SQL Server, the INDEX grant now needed in MySQL builder slots
  (existing slots must add it), and how to read the per-gap report.
- **CLI reference** (`docs/cli.md`): `--generation` semantics after
  decision 11, `--apply-suggested` after decision 12.
- **Feature matrix**: add the full-CRM results; move "in progress"
  wording to final; keep the reduced-schema and cross-build caveats.
- **CHANGELOG** (`CHANGELOG.md`, `## [Unreleased]`): one entry per user
  visible change.
- **Error-code registry**: the plan's engineering standards require every
  stop code to be listed with meaning and remedy in one registry. Check
  whether one exists (the operator guide's "Scope, exit codes" and "Model
  replies and scoring" sections list some). If not, phase 6 is the place
  to add it, and it must include the misleading codes in section 5.4.

## 5. Known problems: symptom, cause, proposed fix

None of these block phase 6, but the docs must state them, and several are
small fixes worth doing in phase 6. Each needs a test that fails before
the fix.

### 5.1 MySQL→MySQL deferred (ALTER privilege)

- **Symptom.** CRM MySQL→MySQL fails the scratch build with MySQL error
  1142 on `ALTER TABLE … ADD FOREIGN KEY`.
- **Cause.** The MySQL scratch builder role is checked to be exactly
  `SELECT, CREATE, DROP, REFERENCES, INDEX, LOCK TABLES`
  (`allowedMySQLGrants`, `experimental/migration/scratch_attest.go`). The
  renderer adds foreign keys and checks with `ALTER TABLE`, which needs
  `ALTER`.
- **Proposed fix (owner already leaned this way).** Render MySQL foreign
  keys and checks **inline** in `CREATE TABLE` for the scratch program,
  ordering tables by dependency and falling back to the deferred form only
  for cycles. Widening the grant to ALTER is the alternative. Widening any
  allowlist or privilege check **requires explicit owner approval**.

### 5.2 SQL Server `tinyint` to MySQL loses 128–255

- **Symptom.** SQL Server `tinyint` (0–255) renders as signed MySQL
  `TINYINT` (−128–127).
- **Cause.** The canonical IR treats `tinyint` as signed. SQL Server's is
  unsigned. The opposite direction was fixed with
  `driver.SQLServerSignedTinyInt` (`internal/driver/verify_compare.go`),
  shared by the renderer and the comparator.
- **Proposed fix.** Render SQL Server `tinyint` as `TINYINT UNSIGNED` on
  MySQL and `SMALLINT` on PostgreSQL, with a source-dialect rule in the
  renderer (`internal/ddl/renderer.go`, `canonicalColumnType`). Do **not**
  change `internal/canonical` to make tinyint unsigned. That was tried and
  broke `TestTinyIntUsesSourceDialectWithoutChangingCanonicalMapping` and
  the golden tests; the package is public API. Bump `RendererVersion`.

### 5.3 `smt sync` has no cascade-path check

- **Symptom.** `sync` can add a foreign key that creates a second cascade
  path, or a cycle, with keys already on a SQL Server target, and fail
  with error 1750 mid-apply.
- **Cause.** `driver.CheckSQLServerCascadePaths` runs on create (after the
  FK phase loads keys, `internal/orchestrator/ddl_plan.go`) and in the
  experimental program (`experimental/migration/deterministic_program.go`)
  but not in `internal/schemadiff/render_deterministic.go`
  (`renderAddedForeignKeys`).
- **Proposed fix.** When the target is SQL Server, run the check over the
  current snapshot's tables (existing plus added keys) before rendering
  the sync plan.

### 5.4 Provider errors reported with misleading codes

- Anthropic "credit balance too low" is reported as `test_author_policy`
  (or `translator_policy`).
- OpenAI `model_not_found` is reported as `test_author_unavailable`.
- An LM Studio context overflow was also reported as a policy stop.
- **Proposed fix.** Classify provider HTTP errors by status and error type
  in the migration HTTP model (`experimental/migration/http_model.go` and
  the Anthropic and OpenAI transports) into billing, model access, context
  length and policy, with fixed safe codes, and document them in the
  registry. Never echo provider message text into reports unless the
  operator opts in.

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
- A behaviour probe with a negative value can fail although unsigned
  widening was accepted structurally. Document it or teach the test
  author's gap note.
- Integration test for SQL Server primary-key storage
  (`PrimaryKeyNonClustered`, mssql reader `loadPrimaryKey`); unit tests
  for `convertProgramTable` with a clustered index and for a
  `programIndex` identity delta.
- Debug log on the `sql.ErrNoRows` fallback in `loadPrimaryKey`.
- Clustered index first in statement order (nit).
- Document total run time with 30-minute local calls.
- A `localhost` hostname test for the loopback timeout rule (only literal
  loopback IPs count as local today, by design).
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
database error is SMT's or the target's problem; `*_policy` and
`*_unavailable` may be a provider billing or access error (section 5.4).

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
- Billing exhaustion shows up as a policy stop. Check the provider
  account before debugging.
- The owner's goal is to test SMT, not model quality. Use the strongest
  available cloud model in both roles.
