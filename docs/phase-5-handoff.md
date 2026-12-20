# Phase 5 handoff: hybrid AI migration qualification

> **Phase 5 is complete** (PR #278). The next phase is described in the
> [phase 6 handoff](phase-6-handoff.md); start there.

This note hands the rest of phase 5 of the
[hybrid AI migration plan](hybrid-ai-migration-plan.md#phase-5-qualify) to
a new implementer. It records where the work stands on 19 December 2026,
what is left, and the rules that govern it. Read it with
[CLAUDE.md](../CLAUDE.md) and [AGENTS.md](../AGENTS.md), which stay
authoritative.

## Where the work is

- **Branch:** `claude/stoic-cray-q6kf9o`. All phase 5 work goes on this
  branch and ships as **one pull request for the whole phase**, now open
  for review.
- **Latest state:** see [Checkpoint](#checkpoint-increment-c-approved) for
  the current head and what was verified there. The branch is pushed.
- **Phases 0 to 4** are merged to `main` (PRs #268, #269, #272, #274,
  #275, #276, #277).

| Milestone | Scope | Status |
|---|---|---|
| M1 | `smt create --generation hybrid` in the experimental CLI | Done, reviewed |
| M2 | Anthropic Messages transport for the migration HTTP model | Done, reviewed |
| M3 | Loopback lab kit, public schema fixtures, sweep runner, admission baseline | Done, reviewed |
| M4 | Widen the hybrid compiler and admission scope, then re-measure | **Done**: A, B, booleans and C approved; M5 uses reduced schemas |
| M5 | Live model runs and the per-direction feature matrix | **Done**: batches 1–6 recorded in the matrix |

Phase 5 is done when the
[feature matrix](experimental-ai-feature-matrix.md) records, per
direction: gaps found, gaps verified, gaps unverified with reasons, and
translator calls. That needs runs with at least two models, several
times each. The owner dropped the original local-model requirement after
three local models wrote test sets SMT rejects; the matrix records them.
Both qualifying models are cloud models (Claude Opus 5.5 and OpenAI
gpt-6.3-astra), each filling both roles. Scope: reduced schemas only; the
current build has OpenAI results for 4 of the 10 reduced directions, and
the Claude results come from earlier builds.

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

> **Status (read this first).** The list below was written before M4
> started. Done so far:
>
> - increment A, collation-neutral text (approved);
> - increment B, typed defaults (approved);
> - booleans (committed as 5a9bc79; its review is pending).
>
> What each one actually does is in the "As implemented" notes of
> [the plan](hybrid-ai-migration-plan.md). What each one measured is in
> the [feature matrix](experimental-ai-feature-matrix.md). Next is
> increment C, offset timestamps, as specified in the plan. See
> [Resuming M4](#resuming-m4) at the end of this document.

Goal: make ordinary columns admissible so that untuned schemas reach the
translator and test author. The two biggest buckets are types or
collations outside the compiler scope and non-numeric defaults. Start
there.

Where the scope lives:

- `experimental/migration/typed_value.go`, `columnTypedShape`: the
  compiler's typed value scope. Before M4 it covered the list below.
  M4 has since added collation-neutral text, booleans and typed
  defaults (see the plan's "As implemented" notes):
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

Candidate additions as first drafted, **superseded** by the plan's M4
increments. Fixed-width `char` was excluded because of padding, and
typed defaults were built as SMT-rendered literal and clock classes, not
as hybrid gap sites:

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

## Checkpoint: increment C approved

- **Increments approved by the independent reviewer:**
  - A (neutral text);
  - B (typed defaults);
  - booleans (5a9bc79);
  - C (offset timestamps, 95328f6).
- **The owner chose reduced schemas** for M5. `smtlab.py reduce` builds
  them, and the feature matrix's "Reduced schemas" section records what
  was removed and the 10 of 18 directions that reach the test author.
- **Reduction fixes:** building the copies found two model-description
  bugs from increment A, now fixed. The reduction itself and those fixes
  were committed after C; check the branch log for their review.
- **Next:**
  - M5's first live batch, on the 10 ready directions, after the owner's
    go-ahead with a call estimate;
  - optionally D (UUIDs), or fixes for the renderer naming limits.

## Resuming M4

### Where to work

The work so far was done in the owner's Mac checkout, on branch
`claude/stoic-cray-q6kf9o`, with the lab containers running there.

Phase 5 ships as **one pull request** for the whole phase. It has not
been opened yet. Open it only after M5's feature matrix is filled in,
and merge it only under the rules in [Working rules](#working-rules).

Never read the owner's SMT secrets file. Live model batches (M5) send
source DDL, never data. Before each batch, state the directions, the
models and the expected number of calls, then wait for the owner's
go-ahead.

### The open decision after increment C

Every one of the 18 sweep directions is still blocked: a schema with
even one catalog gap is not admitted. The remaining gaps after C are
mostly UUIDs (increment D), JSON, fixed-length `char`, arrays and MySQL
`ON UPDATE`. After C, the owner chooses between two ways forward:

- **(a) Keep widening the typed scope** until whole schemas admit. This
  means more increments.
- **(b) Run M5 on reduced schemas.** Drop the columns and objects that
  are still out of scope, and record them in the feature matrix as
  unverified, with their reasons.

Present this choice to the owner. Do not decide it yourself.

### Checklist: adding a value kind

The booleans commit (5a9bc79) is a worked example of this checklist,
all of it in `experimental/migration/`.

1. `types.go`: add the `ValueKind` constant.
2. `typed_value.go`:
   - `boundKind`
   - `typedLexical` (the canonical text form)
   - a shape recognizer called from `columnTypedShape`
   - `scratchTypeSQL` (the source-rebuild declaration for each engine)
   - `nativeValue` (the Go value the driver binds)
   - `canonicalTyped` and `temporalCast` if they apply
3. `scratch_parser.go`, `columnType`: accept each engine's candidate
   declaration and return the kind. Refuse anything that narrows the
   source domain.
4. `deterministic_program.go`, `programTypedColumn`: set the data type
   that `smt create`'s readers report, so the renderer maps it.
5. `scratch_observer.go`:
   - the snapshot projection for each target engine;
   - `typedObservation`, which must parse what that projection returns.
6. The bind enum and validation sites that list value kinds by hand:
   - `proposal.go` (the bind enum);
   - `protocol.go` (`validInput`);
   - `compiler.go` (parameter binding);
   - `evidence_findings.go` (`describeValue`).
7. `typed_default.go`: add a literal or default class if the kind has
   one.
8. `workflow.go`:
   - the translator's per-target declaration;
   - `typedAuthorInstructions`, the bind syntax shown to the test
     author.
9. Tests: shapes, parser accept and refuse cases, and defaults.
   - Use the renderer round trip shown in `typed_default_test.go` and
     `boolean_test.go`, for every source and target pair.
   - Add catalog read-back strings taken from the live labs.
10. Probe the labs by hand: create a table with the new defaults, read
    back the catalog default strings and run the snapshot projection.
    Then run `make build` and a sweep with a new label. Update the
    feature matrix (add a column, keep earlier ones), `CHANGELOG.md` and
    the plan's "As implemented" note.
11. Run gofmt, `go vet`, `go test -short ./...` and `golangci-lint run`.
    Then commit, push, and ask for the independent review.

### Lessons learned

- **The source copy is parsed like a candidate.** The source scratch
  rebuild goes through the same parser as a model's candidate. A source
  rebuild must therefore keep the source's repertoire and capacity, or
  the fidelity check refuses it.
- **Recompute the description in tests.** Tests that mutate a catalog
  must set `c.Description = describeCatalog(c)`, or `validCatalog`
  fails.
- **MySQL defaults are quoted in the catalog query.** The query in
  `native_queries.go` quotes literal defaults on non-numeric columns, so
  all three engines report them alike.
- **SQL Server pads mixed CASE results.** A `CASE` that mixes `CHAR` and
  `VARCHAR` branches pads the result. The boolean projection was fixed
  for this.
- **Write tests from real read-backs.** Engines rewrite defaults when
  they store them. For example, PostgreSQL adds `::text` casts, SQL
  Server adds `((...))` and MySQL writes `utc_timestamp(3)`. Write tests
  from strings read back from the labs, never from assumed spellings.
- **The reviewer's recurring finds were silent narrowing and
  indistinguishable labels.** Narrowing: charset, tier, byte versus
  character length. Labels: UTC versus local time. Ask of every new class
  whether two different source facts could produce the same label.
- **Out of scope means a gap, never a guess.** When something is out of
  scope, prefer refusing it as a catalog gap (fail closed) to
  approximating it.
