# Hybrid AI migration plan

**Phase 6 in progress · 20 December 2026 · decisions 1–13 approved**

This plan changes what the model is asked to do in the experimental AI
migration path. The deterministic renderer writes every part of the target
DDL it can already write. The model translates only the parts the renderer
refuses. The AI-written tests, run against the source, decide whether those
parts are right.

It follows the architecture review in
[issue 264](https://github.com/johndauphine/smt/issues/264). Phases 0–5
are merged. Configured migration roles select experimental hybrid generation
by default. The [decision log](#decision-log) records the current defaults and the
[phase 6 handoff](phase-6-handoff.md) tracks the remaining qualification work.

## Why change

The [design record](ai-schema-verification-plan.md) asked the model to write
the whole target script. The implementation at v1.6.0 then constrains that
script so tightly that the model has nothing left to decide:

- `FreezeNames` fixes every name before the model is called.
- The translator prompt dictates the exact target type declarations.
- `compareScratchCatalog` requires the target's structural shape to equal
  the source's exactly.

To check the answer, SMT already has to know it. Meanwhile `assessFacts`
refuses, before any model call, the features where a deterministic answer
does not exist: computed columns, non-numeric defaults, checks beyond a
column compared with a number, filtered indexes. Those are the same cases
where the deterministic renderer returns `expr.ErrUnsupported` or
`canonical.ErrUnknownType`.

So the model works where it is not needed and is blocked where it would
help. The behavioural tests, which are the valuable part, rarely decide
anything: in the recorded unattended runs every correction came from the
grammar or the structural check.

## The idea in one paragraph

Render the target with the deterministic renderer and collect every place
it cannot translate. Call each of those places a **gap**. If there are no
gaps, no translation call is made. Otherwise, ask the model for one small
SQL fragment per gap, validate each fragment as hostile input, and splice
the fragments into the deterministic script. Build that script and the
source copy in scratch. Check the deterministic regions structurally, as
today. Judge the gaps only by behaviour: the frozen AI-written tests must
exercise every gap, and the target must behave like the source.

SMT already contains the seed of this. `--apply-suggested`
(`internal/orchestrator/diagnose.go`, `internal/driver/ai_schemafix.go`)
asks a model for a single `DEFAULT` or `CHECK` expression and splices it
into deterministic DDL. It has no behavioural check, only a class
heuristic, and it works only for PostgreSQL targets. This plan gives that
splice a real referee and all three targets.

## Owner decisions needed first

These were the initial phase 0 choices. Decisions 11 and 12 below
supersede the temporary choices in rows 3 and 4.

| # | Decision | Recommendation | Status |
| --- | --- | --- | --- |
| 1 | The design record says "AI authors the entire candidate and every replacement" and excludes hybrids. Hybrid mode supersedes that for its own path. | Approve for a new mode. Leave the record's text in place and add a dated note that links here. | **Approved** 19 December 2026 |
| 2 | The scratch policy in `CLAUDE.md` and `AGENTS.md` permits only "the exact bytes of a complete candidate parsed and validated". A hybrid candidate is composed by SMT from deterministic bytes plus validated model fragments. | Amend the policy in a reviewed change before any fragment reaches a database. Keep scratch-only execution, attestation, consent and replay unchanged. | **Approved** 19 December 2026 (option C) |
| 3 | What happens to whole-script mode. | Keep it as an explicit research mode (`generation: ai`). Do not change what `auto` selects until hybrid has passed [phase 5](#phase-5-qualify). | **Approved** 19 December 2026 |
| 4 | Whether `--apply-suggested` keeps writing unverified AI expressions into a production plan. | Keep it unchanged for now. Decide its fate after phase 5, when a verified alternative exists. | **Approved** 19 December 2026 |
| 5 | Whether a verified hybrid script may ever be applied to a real target. | Out of scope. The design record already makes apply a separate milestone. | **Approved** 19 December 2026 |
| 6 | How phase 1 handles renderer output that fails the whole-script grammar and drops collation and identity options. | Option B: run the renderer's real bytes as a zero-gap hybrid candidate and report differences; fix the renderer gaps separately. | **Approved** 19 December 2026 |

### Decision log

**Decision 1 · approved · 19 December 2026.** The owner approved hybrid as
a new generation mode. In that mode the deterministic renderer writes all
the target DDL it can, and the model writes only the fragments for gaps
the renderer refuses. This sets aside the design record's rule that AI
authors the entire candidate, for hybrid mode only. The rule still governs
whole-script mode, which is unchanged. The approval does not amend the
scratch policy (decision 2) and does not decide what `auto` selects
(decision 3). The design record carries a dated note that points here.

**Decision 2 · approved · 19 December 2026.** The owner approved option C
for checking model text, and the policy wording that goes with it. Three
options were weighed:

- **A. Keep the whole-script parser** as the only check. Rejected: the
  parser would have to accept every gap construct, which recreates the
  parser growth the review criticised.
- **B. Two trust levels.** Renderer output is trusted like ordinary
  `smt create` output. Each model fragment must pass a positive allowlist
  grammar for its gap kind and target engine, and is inserted unchanged.
- **C. B plus structural checks on the composed script.** Approved.

The scratch policy in `CLAUDE.md` and `AGENTS.md` now allows two kinds of
candidate: a whole script validated as before, or a hybrid candidate whose
bytes outside the gap sites come unchanged from the renderer and whose
fragments each passed their grammar and sit verbatim at their gap site.
Both modes record the exact bytes executed, and replay runs those bytes.
Scratch-only execution, attestation, consent, restricted sessions,
confirmed cleanup and the absence of any deployment path are unchanged.

Option C adds two checks that implement this policy rather than state it:
the composed script has exactly the renderer's statements, and no
fragment spans two statements. Step 7 of the run below carries them.

Two constraints follow for the fragment grammar. It must be an allowlist
per target engine, including its functions, because some engines allow
side effects in defaults. It must also handle MySQL's backslash escapes,
which `ValidateTargetExpression` does not.

**Decision 6 · approved · 19 December 2026.** Phase 1 found that the
renderer's real output fails the whole-script grammar, and that the
renderer drops column collation and identity options. The owner chose
option B. `Verify` runs the renderer's real bytes and reports their
differences, so phase 1's done-when now says "report every difference".
The two renderer gaps are filed as issues 270 and 271 and fixed
separately. The owner also confirmed the policy reading: a script made
entirely of SMT's own deterministic renderer output is a hybrid candidate
with zero gaps, so the approved scratch policy covers it without the
whole-script grammar. The rejected options were fixing the renderer first
(A) and a special grammar-friendly rendering profile (C), which would not
test the bytes `smt create` executes.

**Threat model · owner note · 19 December 2026.** SMT is meant for
trusted sources inside a corporate network, so a hostile source database
is not an expected threat. The safeguards on deterministic programs stay
because they mainly protect other inputs: replay bundles read from files,
catalog readers supplied by library callers, and the renderer's own bugs.
Judge future hardening against this model.

**Decisions 3, 4 and 5 · approved · 19 December 2026.** The owner accepted
the recommendations for all three.

- **Decision 3.** Whole-script mode stays as an explicit research mode,
  selected with `generation: ai`. What `auto` selects does not change
  until hybrid has passed [phase 5](#phase-5-qualify). Making hybrid the
  default, or the only mode, is deferred to that point, not ruled out.
- **Decision 4.** `--apply-suggested` stays unchanged for now. Its fate is
  decided after phase 5, when a verified alternative exists.
- **Decision 5.** Applying a verified hybrid script to a real target is
  out of scope. Apply stays a separate milestone that needs its own
  decision, as the design record already says.

**Decision 7 · approved · 19 December 2026.** Issue 261 asked what a
connected scenario should do when one source action fails. The owner chose
a bounded repair. The test author gets one more proposal, and its feedback
names only the failing step's table, operation and position in that
table's case, all of which the author chose. It never carries the source's
observation. The repair is separate from `MaxTestRepairs`, and a second
failure stops the run as before. The rejected options were falling back
to independent cases, and keeping the stop with a separate outcome
category.

**Decision 8 · approved · 19 December 2026.** The sensitive gate (gate 3
of the [gap gates](#gap-gates)) is decided from the source reference for
the two admitted gap kinds, not from a second target build. Their absence
has fixed semantics on every supported engine in strict mode. A column
without a default stores NULL when it is nullable, and rejects the insert
when it is not. A rejection attributed to a check by name cannot happen
without that check. The omitted-fragment build comes back when a kind
without fixed absence semantics is admitted, such as computed columns or
index filters. The rejected option was the build the plan first
described. It needs neutral fills, a workaround for MySQL, which refuses
`DEFAULT NULL` on a NOT NULL column, and a per-step comparison so that
one omitted gap does not hide another in the connected sequence.

**Decision 9 · approved · 19 December 2026.** A gap that fails the
exercised or sensitive gate may earn the test author a repair, which
extends decision 7. A run gets at most one repair based on the source
reference, whichever kind comes first: the connected step or the gaps. A
gap repair carries one fixed code and the uncovered gap IDs, and nothing
the source observed. Author calls stay at `MaxTestRepairs` plus two. The
rejected options were a separate gap repair on top of the connected one,
and no gap repair at all.

**Decision 10 · approved · 19 December 2026.** For phase 5 the owner
chose the following:

- The product path is an experimental `smt create --generation hybrid`
  under the AI rules. Phase 5 kept `auto` on whole scripts for configured
  roles until decision 11.
- The live runs use two models: Claude as the cloud model and a local
  model served by LM Studio on loopback. Claude is reached through a new
  Anthropic Messages transport with the same remote-route rules as
  OpenAI Responses.
- Scratch labs come from a loopback-only lab kit for development. It is
  never for real servers.
- The untuned public schemas are Sakila (MySQL), Pagila (PostgreSQL) and
  Northwind (SQL Server), each loaded in its native engine.
- Live runs send source DDL, and never data, to the cloud model. The
  owner gives a go-ahead before each batch.

**Decision 11 · approved · 20 December 2026.** Switch `auto` to hybrid
now when migration roles are configured. Without roles it stays deterministic.
Keep explicit `ai` for whole-script research, drafts and source files.
A failed hybrid run stops in that mode. Retain the test-only harness
until the executable verifies all nine unreduced CRM directions unattended
with equivalent behavioural coverage and its replacement is reviewed.

**Decision 12 · approved · 20 December 2026.** Deprecate
`--apply-suggested` now and remove it in the next major version.
Allow marked, unverified expressions only in a preview for manual review.
Refuse the flag together with `--apply` before opening any connection.
Hybrid verification remains confined to scratch.

**Decision 13 · approved · 20 December 2026.** Cross-engine hybrid
scratch runs may verify a shared domain for inserts. Report the limits
of that comparison alongside the verdict and retain them in replay
evidence. Keep the ordinary rules for same-engine verification, broader
operation scopes, deterministic verification and whole scripts. A pass
on frozen examples does not establish full type, collation, update or
delete equivalence. See the [projection rules](experimental-ai-feature-matrix.md#shared-insert-domain).

**Follow-up · 20 December 2026.** The owner requested direct updates
and deletes in the nine-direction CRM sweep. The
[connected write scope](experimental-ai-feature-matrix.md#shared-write-domain)
uses the same value restrictions and records its own limitations. It
requires all three operations on every table. The insert-only default,
native pair checks for partial scopes, and production rendering stay
unchanged. Automatic clock refresh and untested cascades remain open.

## How a run works

1. **Preflight.** Unchanged: mode, consent, lab trust, scratch attestation.
2. **Read the source.** Unchanged readers. The catalog must now carry the
   facts gaps need, such as computed definitions and default expressions,
   so the matching `assessFacts` refusals are removed as each gap kind is
   admitted.
3. **Render with gap collection.** The deterministic renderer runs in a
   mode that records each untranslatable site and continues, and no longer
   stops at the first one. The output is a skeleton plus a gap list.
4. **Author tests.** The test author receives the source description and
   the gap list. The gap list comes from the source and from renderer
   capabilities, never from a translation, so role isolation holds. The
   suite is frozen before any fragment exists.
5. **Establish the reference.** Unchanged: run the frozen suite twice on
   fresh source copies.
6. **Request fragments.** One translator call returns one fragment per gap
   as JSON. No DDL statements, no names, no types outside type gaps.
7. **Validate and compose.** Each fragment passes a positive grammar for
   its kind and target. SMT splices accepted fragments through renderer
   overrides. Deterministic regions must be byte-identical to the skeleton.
   The composed script must have exactly the skeleton's statements, and no
   fragment may span two statements.
8. **Build and check structure.** Run the composed script in target
   scratch. The structural gate applies to everything outside gap sites.
   Gap sites are recorded and exempt, because no expected shape exists.
9. **Judge behaviour.** Run the frozen suite on the target and compare
   with the reference. Apply the [gap gates](#gap-gates).
10. **Correct.** Feedback names the gap, the synthetic input and the
    observed difference. The model returns replacement fragments for the
    failing gaps only. Budgets and no-regression selection are unchanged.
11. **Select, replay, report.** Unchanged, with a per-gap table in the
    report.

### Gap kinds

| Kind | Raised today by | Fragment the model returns |
| --- | --- | --- |
| Default expression | `driver.ExpressionRenderError{Kind: "default"}` | One value expression |
| Check predicate | `ExpressionRenderError{Kind: "check"}` | One boolean expression |
| Computed column | `ExpressionRenderError{Kind: "computed"}` | One value expression, plus stored or virtual |
| Index filter | Legacy rewrite ending in `expr.RejectUnknownFunctions` | One boolean expression |
| Unknown type | `canonical.ErrUnknownType` | One type declaration from an allowlist |

Each gap has a stable ID, its table and column or object, the source
expression, the source and target dialects, and the types of the columns
it references. Admit the kinds in the order above. Unknown types come
last, because they also change how test values are bound.

### Trust classes

Whole-script mode treats every byte as hostile, which is why it needs a
full statement parser (`scratch_parser.go`, 853 lines) covering each
engine's subset. Hybrid mode has two classes:

- **Deterministic bytes** come from SMT's renderer. They carry the same
  trust as ordinary `smt create` output and need no statement grammar.
- **Model fragments** are hostile. They are validated by a positive
  expression grammar per target: known operators, literals, an allowlist
  of functions, and only columns of the gap's own table.
  `ValidateTargetExpression` is a structural guard and is not sufficient
  on its own; the fragment grammar replaces it for this path.

Scratch isolation, restricted roles and confirmed cleanup still apply to
everything, whoever wrote it.

### Gap gates

A gap is **verified** only if all three hold:

1. **Exercised.** At least one frozen action writes or reads through the
   gap. A check predicate also needs one rejected write attributed to it.
2. **Matched.** Every action that touches the gap matches the source.
3. **Sensitive.** The suite can tell the fragment from its absence. SMT
   builds a second target copy with the fragment omitted (no default, no
   check, no filter) and requires at least one frozen action to differ.
   Computed columns and types have no neutral omission, so they need a
   test that observes the stored value. For defaults and checks,
   [decision 8](#decision-log) decides this from the source reference
   instead, because their absence has fixed semantics.

A gap that fails gate 1 or 3 is reported as *unverified, tests
insensitive*. It blocks `verified_for_suite`, and it is not sent to the
translator, because the fragment may be right. The test author gets one
bounded repair with the gap ID only.

Some defaults are not repeatable, such as clocks and UUID generators. For
those, compare the class of the stored value (present, valid for the type,
differs between rows where the source's does) and say so in the report.

## What is reused, changed and retired

| Area | Hybrid mode |
| --- | --- |
| Lab trust, attestation, leases, cleanup, consent | Reused unchanged |
| Catalog readers, name freezing | Reused; refusals narrowed as gap kinds are admitted |
| Test protocol, compiler, observer, reference capture | Reused; gap focus and gap gates added |
| Evidence, signing, replay, reports | Reused; per-gap records added |
| Retry loop (`translationSteps`), selection | Reused; unit of correction becomes the fragment |
| `internal/ddl` renderer | Changed: gap-collecting mode and overrides for all targets |
| `renderSourceCopy` | Replaced by the deterministic renderer's same-dialect path, checked by read-back |
| Statement parser (`scratch_parser.go`) | Not used by hybrid; stays for whole-script mode and `--source-ddl` |
| Exact structural gate | Kept for deterministic regions; gap sites exempt |
| Test-only CRM harness (`full_crm_*_test.go`) | Retired once the product path passes the same fixtures |

## Phases

Each phase is a reviewable unit on its own topic branch. Default tests
stay hermetic. Live gates follow [live acceptance](live-acceptance.md) and
the unattended rule in the agent guide.

### Phase 0: Decisions and policy

- Record the owner decisions above. *Done for decisions 1–5 on
  19 December 2026.*
- Amend the scratch policy text in `CLAUDE.md` and `AGENTS.md`. *Done on
  19 December 2026, with the wording the owner approved.*
- Add `hybrid` to `GenerationMode` and to `ResolveSelection`, refused
  until phase 3 lands. *Implemented: config loading accepts the mode like
  `ai`, and `smt create` refuses it with a hybrid-specific error unless an
  explicit override or the TUI selects another mode.*

**Done when** the policy change is merged, and the existing `smt create`
routing tests in `cmd/smt` pass unchanged.

### Phase 1: Verify any candidate

Make the behavioural harness independent of who wrote the script. This is
useful on its own: it tests the deterministic renderer against the source.

- Add a `Verify` entry point beside `Plan` and `Replay`. It takes a
  candidate from a trusted author and runs test authoring, reference
  capture, build, comparison and replay. No translator role. *Implemented
  in `experimental/migration/verify.go`. The candidate still passes the
  whole-script validation, so deterministic output must fit that grammar.
  Only hybrid composition ([phase 3](#phase-3-fragments-and-composition))
  changes this.*
- Use the deterministic renderer's same-dialect output for the source
  copy.
- Add a CLI form that verifies deterministic output for the configured
  pair.

**Done when** all nine directions run the survey schema through `Verify`
on deterministic output with zero translator calls, report every
difference accurately, and catch a seeded renderer defect (wrong identity
seed). *Amended 19 December 2026 (decision 6): the renderer drops column
collation ([issue 271](https://github.com/johndauphine/smt/issues/271)) and
identity options ([issue 270](https://github.com/johndauphine/smt/issues/270)),
so "verify" became "report every difference". Fixing those is separate
work.*

#### Design: deterministic candidates in scratch

The whole-script grammar refuses the renderer's real output (qualified
names, the renderer's constraint names, MySQL table options,
`AUTO_INCREMENT` and `ALTER TABLE`). Decision 6 lets SMT run its own
renderer's bytes in scratch without that grammar. A zero-gap hybrid
candidate is exactly that. An independent design review on 19 December
2026 rejected the first draft, which trusted a plan handed in by the CLI.
This version takes in the findings of that review and of a second one
the same day, which found the check-predicate injection described below.

- **Provenance comes from the code path, not from Go types.** A generic
  helper can forge any argument type, so no constructor may accept a plan
  or SQL from outside. The program is rendered inside
  `experimental/migration` by unexported code, from the same
  `req.SourceCatalog` that passed `assessFacts`. Callers, including the
  CLI, only choose the deterministic author. They never pass a plan, SQL
  or names.
- **One renderer, no side effects, no AI.** The program calls the same
  `ddl.Renderer` methods that `smt create` calls (`CreateTableWithFidelity`,
  `CreateIndexDDL`, `CreateForeignKeyDDL` and
  `CreateCheckConstraintDDL`), in the same order: tables, then indexes,
  foreign keys and checks. `renderDDLPlan` only wraps those methods with
  source loading, state writes, artifacts, review, diagnosis and
  `--apply-suggested`, so it needs no refactor, and none of those hooks
  can reach a program. Render options are constants: the names are
  unqualified, unknown types are refused, the fidelity profile is `legacy`,
  the source dialect is the catalog's engine, and strict expression mode
  is on (`WithStrictExpressions`, below). Strict mode changes no accepted
  output: wherever it accepts an input, its bytes equal the default
  renderer's, and a test pins that for all nine pairs. The program records
  the object names it emitted. The primary key name comes from
  `Renderer.PrimaryKeyName`, the same function the table statement uses,
  so names are never recomputed separately.
- **Hostile source text.** The catalog is not trusted input. `Verify`'s
  reader is caller-implemented, and a replay catalog comes from the
  caller's bundle. The second review showed that a check predicate such as
  `a > 0); DROP TABLE victim; --` passes `assessFacts` and renders, through
  the string-rewrite fallback, into two statements in every direction.
  Program mode closes this in three layers.
  - *Before rendering*, every check must parse into a closed `expr` tree
    (`expr.Closed`: no `Raw` node and no unknown function), and defaults
    are limited to numeric literals and `NULL`. Computed columns, filtered
    indexes and expression indexes are refused.
  - *While rendering*, strict expression mode refuses every DEFAULT and
    CHECK that the IR cannot render for the target, instead of falling
    back to the string rewrites. A closed tree is necessary but not
    sufficient: the IR still declines some closed shapes on some targets
    (a `LIKE` whose pattern is not a literal, a regex match on SQL Server,
    `AT TIME ZONE` off PostgreSQL, one-argument `CONCAT`). Strict mode also
    refuses computed columns, filtered and expression indexes, and the
    verbatim override splice points, on every target.
  - *After rendering*, each statement must start with the exact
    unqualified prefix its kind produces for its own table and object. The
    parenthesis that prefix opens must close at a fixed tail: nothing for
    tables, indexes and checks, the MySQL table options, or a foreign
    key's `REFERENCES` clause and closed action list. A table with a
    primary key must name the bound key. No `;`, comment, backslash or `$`
    may appear outside literals and quoted identifiers. Backslashes are
    refused everywhere, because their meaning inside literals differs
    between engines and settings, and `$` is refused so PostgreSQL dollar
    quoting cannot open a literal the check does not see.

  The render path is fuzzed with hostile check, default and name text.
  The fuzz oracle is independent of the lexical check: every accepted
  check predicate must parse back, in the target's dialect, into a closed
  tree. Identifiers are quoted with escaping by the renderer.
- **Closed type shapes.** The catalog-to-table conversion maps each column
  from a closed set of type shapes per engine (name, length, precision,
  scale, fractional seconds). It never copies `NativeType` text into the
  renderer input.
- **Confinement.** Statements are rendered unqualified, so the bytes do
  not embed a namespace. The leased session already pins `search_path`,
  `DATABASE()` and the SQL Server default schema to the attested
  namespace. Attestation compares the session's default schema
  (`SCHEMA_NAME()`, `current_schema()`, `DATABASE()`) with the namespace,
  and a hermetic test pins the refusal on all three engines, because
  unqualified rendering depends on it. Every foreign key's referenced table must be a catalog table.
  Statement kinds are limited to table, index, primary or unique key,
  foreign key and check. Statement count and size keep the parser's
  limits (1024 statements, `maxScriptBytes`).
- **Execution.** `ScratchRequest` gains an unexported program field that
  only this package sets. When it is present, the native factory skips
  the grammar and runs the program's statements through the same leased
  builder session, lock check and timeouts. A rejection cites the
  statement index and kind. The renderer's real output can meet any
  statement-level refusal, so for programs every server error is a
  rejection except those that can mean the session was lost, cancelled or
  shut down, and lock timeouts, deadlocks and serialization failures. The
  labs use short lock waits, and contention is the lab's condition, not a
  verdict on the candidate. A rejection is reported only after the lease's
  tables are confirmed unchanged (MySQL: the full identity projection) and
  the lease lock is confirmed held. Anything else is uncertain and
  quarantines the slot. Programs skip `Validate`, so the workflow sends
  them only to this package's native factory, which re-renders and checks
  them itself. A caller-implemented `ScratchFactory` never receives one. The program is built from
  each statement's SQL, never from `Plan.SQL()`, whose comments carry
  raw names.
- **Cleanup order.** The drop order comes from `dependencyOrder` over the
  catalog's foreign keys, not from creation order. Cycles are refused, as
  the grammar refuses them today.
- **MySQL identity.** With foreign key checks on, `ADD FOREIGN KEY` uses
  the copy algorithm and rebuilds the table. Before each statement the
  full identity projection must equal the lease's recorded identities.
  After it, the only accepted change is that the touched table's old
  identity disappears and one never-seen identity replaces it. Anything
  else marks the lease uncertain and quarantines the slot. Names outside
  the MySQL identity pattern (lowercase, at most 48 characters) are
  refused up front.
- **Names.** The CLI does not derive names. Verify passes the renderer's
  emitted names as `TargetOverrides` internally, refusing any name the
  target would truncate or fold, and mapping the MySQL primary key to
  `PRIMARY`. SMT's own normalization is accepted: on PostgreSQL it
  lowercases, slugs and hash-truncates long names, exactly as
  `smt create` does, so the program tests what create would run. A name
  the server itself would truncate or fold is refused. Before rendering,
  the program also applies each engine's namespace rules. Unique
  constraints render as unique indexes, so they share the index
  namespace. PostgreSQL keeps tables, indexes and primary key indexes in
  one relation namespace per schema. SQL Server keeps tables and
  constraints in `sys.objects`. MySQL reserves the index name `PRIMARY`
  and keeps foreign key and check names schema-wide. SQL Server and MySQL
  names are compared case-insensitively. A MySQL foreign key name is also
  kept free among its table's indexes, because MySQL creates an index under
  that name when no existing index supports the key. On PostgreSQL a table
  name may not start with `pg_`: PostgreSQL searches `pg_catalog` before
  the leased schema unless `search_path` lists it, so an unqualified
  reference to such a name could resolve to a catalog relation.
- **Replay re-renders.** A replay bundle is caller-supplied, so replay
  cannot trust its script. For a deterministic candidate, replay re-renders
  from the bundle's frozen catalog and names. It runs only if the result is
  byte-for-byte equal to the saved script, so the run stays model-free and
  executes the same bytes. The bundle records the `RendererVersion` and
  render options in a `Renderer` record, and `BundleVersion` is 4, so
  older binaries refuse these bundles. Earlier bundle versions still
  replay, but never as deterministic candidates: a `Renderer` record is
  present exactly when the author is deterministic, and only on version
  4. A renderer version mismatch refuses replay. Render
  options are constants, never read from the bundle: unknown types are
  refused, the fidelity profile and source dialect are fixed, and a
  bundle that records anything else is refused.
- **Source copy.** The source copy keeps `renderSourceCopy`, because it
  preserves the collation and identity facts the renderer drops. Using the
  renderer's same-dialect output for it waits on issues 270 and 271.
- **Authorship is a label.** `CandidateAuthor` records who wrote the
  script. The value `deterministic` (`DeterministicAuthor`) is reserved.
  It selects the in-package render path, and `Verify` refuses it with a
  caller-supplied script or caller-supplied names. Nothing treats the
  label as a trust signal. Trust comes only from the in-package render
  path and the byte comparison on replay.
- **CLI.** `smt create --generation deterministic --verify` runs `Verify`
  with the deterministic author for the configured pair. It needs the
  test-author role, the scratch configuration, lab trust and, for a remote
  author, `--allow-cloud`. It has no apply path.

### Phase 2: Gaps in the renderer

- Define `Gap` and a gap-collecting render mode for all three targets.
- Generalise the existing expression overrides
  (`cloneTableForExpressionSplice`) to every gap kind and target.
- With no overrides, output must be byte-identical to today's, so
  `RendererVersion` does not change.

**Done when** golden tests show unchanged default output, and unit tests
cover collection and override for each gap kind on each target.

#### Design: gap mode as built

- **Package.** `internal/ddl/gaps` is a leaf below both renderers. It
  defines `Kind`, `Gap`, `ColumnRef` and `Sites`. `Renderer.WithGaps(sites)`
  turns gap mode on for the postgres, mssql and mysql targets.
  `pgddl.Options.Sites` does the same for the PostgreSQL renderer.
- **Gap mode implies strict mode.** A site becomes a gap only where strict
  mode would refuse it because only a legacy rewrite could translate it:
  - a DEFAULT or CHECK outside the expression IR;
  - every computed column;
  - every filtered index on PostgreSQL and SQL Server;
  - a plain column whose source type has no mapping, under the `fail`
    unknown-type policy.

  The legacy pipeline is never used. Computed columns and index filters
  have no IR path, so they are always gaps. Other refusals in strict mode
  still fail:
  - the override fields;
  - expression index keys;
  - a MySQL filtered index (MySQL has no filtered indexes);
  - a MySQL `ON UPDATE` expression outside the IR;
  - a computed column with no expression;
  - an unknown type on an identity, computed or defaulted column.

  The lossy unknown-type policies (`warn`, `text_fallback`) produce no
  type gaps.
- **Placeholders and fills.** `Sites` holds the fills, keyed by gap ID.
  With no fill, a site renders as `<<smt-gap:NONCE:ID>>`, where `NONCE` is
  random for each `Sites`, so source text cannot forge one. A gap ID is the
  kind plus a hash of the table and site names, so it is stable across
  runs. `Sites.Compose` replaces placeholders with fills, and a render with
  the same fills must equal it. That proves, byte for byte, that the
  renderer changes nothing outside the sites because of the fills. It
  does not prove that a fill stays syntactically inside its site; a fill
  such as `1) --` would not. Keeping fills contained is the phase 3
  fragment grammar's job. `Sites.Unused` reports fills that no site
  consumed, such as a fill for a site the renderer translated itself.
- **Scopes.** Each table, index, check or lone column render records its
  gaps in a scope and commits them only if the render succeeds. A failed
  render leaves no gap behind that appears in no skeleton.
- **Fixed wrappers.** SMT writes the bytes around every fill. The fill is
  placed verbatim, with no target post-processing, such as MySQL's
  default form or the boolean rewrites.

  | Kind | Wrapper |
  | --- | --- |
  | Default | `DEFAULT (fill)` |
  | Check | `CHECK (fill)` |
  | Index filter | `WHERE (fill)` |
  | Computed | PostgreSQL `GENERATED ALWAYS AS (fill) STORED`; SQL Server `AS (fill)` plus `PERSISTED` when the source persists it; MySQL `GENERATED ALWAYS AS (fill) VIRTUAL` or `STORED` |
  | Type | the fill is the column type |
- **Computed storage comes from the source,** not from the model. This
  narrows the "plus stored or virtual" in the [gap kinds](#gap-kinds)
  table. SMT always renders STORED on PostgreSQL, as the default renderer
  does.
- **Facts.** Each gap records:
  - its table and column or object;
  - the source expression, or the source type for a type gap;
  - both dialects;
  - the renderer's reason;
  - the columns it involves, with their source types.

  The involved columns are found by a lexical scan of the expression
  against the table's column names, which is not a parser.
- **Table context.** Gaps arise in table, index and check renders. A lone
  column definition must name its table first (`WithGapTable`), or a gap
  in it is an error.
- **Errors.** The unknown-type error keeps its text, and now also unwraps
  to `canonical.ErrUnknownType`.
- **Overrides.** `--apply-suggested` keeps its PostgreSQL-only override
  fields until phase 6. Fills are the general mechanism, and gap mode
  refuses the override fields as strict mode does.

### Phase 3: Fragments and composition

- Define the fragment request and reply protocol, with strict JSON schema
  where the provider supports it.
- Write the per-target fragment grammars. Fuzz them. Test them
  differentially against each real engine.
- Compose candidates and record which bytes are deterministic and which
  are model-authored.
- Run end to end with scripted models and fake sessions: a good fragment,
  a refused fragment, a wrong fragment that is then corrected, a
  regression, and replay with no model.

**Done when** the hermetic suite passes and no fragment can reach
`ExecContext` without passing its grammar.

#### Design: fragments and composition

Phase 3 lands in three milestones. Each one gets an independent review,
and the phase ships as one PR.

1. **Fragment grammar** (`internal/ddl/fragment`).
2. **Hybrid programs.** These cover composition, provenance, catalog
   admission and scratch execution.
3. **Fragment protocol and hybrid workflow.** This covers correction,
   evidence and replay.

**Fragment grammar.** `fragment.Check(text, context)` accepts a fragment
only if the whole text is one production for its gap kind and target:

- a value expression for defaults and computed columns;
- a boolean expression for checks and index filters;
- one type declaration for unknown types.

The context names the target, the kind and the physical columns of the
gap's own table. The grammar is positive and closed.

- **The lexer allows only:**
  - plain `'...'` literals with `''` escapes;
  - unsigned decimal numbers;
  - the target's own quoted identifiers (`"..."`, `[...]` or `` `...` ``);
  - bare words;
  - a short operator set.

  It refuses:
  - comments, separators, backslashes, dollar signs, variables (`@`) and
    `::` casts;
  - prefixed literals (`N'..'`, `E'..'`, `X'..'`);
  - bitwise operators;
  - control characters, and non-ASCII outside literals;
  - MySQL's `||`.
- **Columns** must be the gap table's own columns.
- **Functions** come from a per-target allowlist with bounded arities: pure
  numeric, string and date functions, the target's clock and UUID
  generators, `COALESCE`, `NULLIF` and `CASE`. Nothing with side
  effects, file or network access, sequences or subqueries is allowed,
  and nothing reads or changes session or server state by name. Some
  results still depend on session settings, such as the time zone,
  `DATEFIRST` or `lc_time`; the behavioural suite judges those.
- **Types** come from a per-target allowlist with bounded arguments. That
  covers `CAST` targets and type gaps.
- **Limits:** 4 KiB, 512 tokens and nesting depth 32.

Refusals use fixed codes. A refusal never echoes the fragment. The
grammar checks containment and shape, not meaning: an accepted fragment
can still be wrong, and the behavioural suite judges that.

The grammar is fuzzed. It is also tested differentially against a real
engine: every accepted fragment must prepare as exactly one expression,
returning one column, with no syntax error. These tests run where an
engine is configured; the hermetic suite skips them.

**Hybrid programs.** The deterministic program gains a gap mode. It
renders through `Renderer.WithGaps` and keeps each statement's skeleton
and gaps, along with the target context the model needs: the physical
table and column names, and the target types.

Composition works like this:

- Every fill must pass the grammar, and only the gap's own columns are
  in scope. A default has no columns in scope.
- SMT renders again with the fills. The result must equal the skeleton
  with each placeholder replaced by its fill (`Sites.Compose`), with the
  same statements, and every statement must still pass the program's
  post-render check.
- Provenance records each fill's statement, byte offset, length and gap
  ID. That marks every model-authored byte.

The native scratch session renders the program again from the catalog,
the names and the fills, and checks every fill again before any
statement runs. So no fragment reaches `ExecContext` without passing its
grammar at the execution boundary.

**Gap kinds run end to end in plan order.** Phase 3 admits default gaps
on numeric columns and check gaps. Computed columns, index filters and
unknown types are covered by the grammar and by composition, but the
catalog still refuses them until their test bindings and structural
rules exist.

For the admitted kinds:

- **Source expression.** It must pass the same grammar in the source
  dialect, against the source table's columns (none for a default), or it
  stays a catalog gap.
- **Source copy.** The reference source copy places the source
  expression verbatim. That is safe because it passed the grammar.
- **Structural gate.** It still compares whether a default or check
  exists, and the check's name and state, but not the expression at a
  gap site. Behaviour judges the expression.

**Protocol.** In hybrid mode the translator receives the gap list and no
whole-script instructions.

- **Request.** Each gap carries:
  - its ID and kind;
  - the physical table and column or object;
  - the source expression;
  - both dialects;
  - the involved columns with their source and target types.
- **Reply.** One JSON object, `{"fragments":[{"id":...,"sql":...}]}`,
  with exactly one fragment for each requested gap. The reply is under a
  strict JSON schema where the provider supports one.
- **Corrections.** A correction names the failing gaps, and the model
  returns replacements for only those gaps:
  - a refused fragment comes back with its gap ID and refusal code;
  - a build rejection with the gaps in the failing statement;
  - a behaviour difference with the gaps on the failing step's table,
    plus the step's input and both observations.

  Fragments that are not replaced carry forward.

The attempt budget, repeated-candidate detection and no-regression
selection are unchanged. A schema with no gaps makes no translator call.

**Evidence and replay.** The bundle version moves to 5. Each attempt
records its fills and provenance, and the report lists each gap with its
status.

Replay needs no model. It renders the selected attempt again from the
saved catalog and fills, checks every fill against the grammar again,
and requires the saved bytes exactly.

**Outcome cap.** Phase 3 reported every gap as *unverified, gates not
implemented*, so a run with gaps reached `incomplete` at best. Phase 4's
gap gates now decide each status, and a gap that is not verified still
caps the run at `incomplete`.

#### Design: fragment grammar as built

The first milestone is `internal/ddl/fragment`. `fragment.Check(text,
Context{Target, Kind, Columns})` returns nil or a `*Refusal` with a fixed
code and a byte offset. The `Codes` registry gives each code's meaning
and a remedy, so a refusal can go back to a model as is.

The build refines the design in six places:

- **One line.** Line breaks are refused, along with every other control
  character outside a literal. A fragment can never start a line of a
  saved script, so client commands such as sqlcmd's `GO`, MySQL's
  `DELIMITER` and psql's backslash commands cannot appear.
- **Operator runs.** PostgreSQL lexes a run of operator characters as
  one operator. A run is accepted only when it is one known operator
  followed by unary signs, as in `>=-1` and `*-2`. A run such as `%-2`
  or `!=-1` is refused, because PostgreSQL would read it as one unknown
  operator.
- **Reserved words.** Each target's reserved list is the engine's own:
  - PostgreSQL's `pg_get_keywords()` entries that are not fully
    unreserved;
  - MySQL's `information_schema.KEYWORDS` entries marked reserved;
  - SQL Server's documented list.

  A bare reserved word is never a column, so a column with that name is
  written quoted. Bare names match the gap table's columns exactly, after
  lower-casing on PostgreSQL.
- **Call syntax.**
  - A function name must be followed directly by `(`, since MySQL parses
    `NOW ()` differently.
  - Quoted and qualified function names are refused.
  - MySQL's `NOT` takes exactly one parenthesised predicate, and nothing
    may extend it: `NOT (a) < 0` is refused. `HIGH_NOT_PRECEDENCE`
    changes what an unparenthesised `NOT` applies to.
- **Client tools and targets.**
  - On SQL Server, `$(` is refused inside literals and quoted
    identifiers, because sqlcmd expands `$(VAR)` there.
  - MySQL has no partial indexes, so an index-filter gap on MySQL is a
    context error.
  - Padding and repeat functions (`LPAD`, `RPAD`, `REPLICATE`) are left
    out of the allowlists, because a single call can allocate gigabytes.
- **Shapes.** The grammar tells predicates from values. A check or
  filter must be a predicate, and a default or computed column must be a
  value. A predicate is never a function argument, a `CASE` result or a
  comparison operand. On SQL Server, a column or `NULL` is a value only.

The tests have three layers:

- **Hermetic tests.** They pin each accepted form and each refusal code.
- **Fuzzing.** `FuzzCheck` holds the invariants: Check is deterministic,
  refusals never echo text, and accepted text holds only the grammar's
  alphabet outside literals.
- **Engine tests.** When `SMT_FRAGMENT_PG_DSN`, `SMT_FRAGMENT_MSSQL_DSN`
  or `SMT_FRAGMENT_MYSQL_DSN` is set, the tests run:
  - the accepted corpus;
  - 3,000 grammar-generated fragments per engine;
  - every allowlisted type and CAST target at its argument bounds;
  - every allowlisted function at its arity bounds;
  - a two-way check of the reserved lists against each engine's keyword
    catalog.

  The run on PostgreSQL 16, SQL Server 2022 and MySQL 8.0 found no
  grammar defect. It did lead to two fixes before the milestone closed:
  an even argument count for MySQL's `JSON_OBJECT`, and reserving MySQL's
  `SELECT` modifiers.

#### Design: hybrid programs as built

The second milestone is in `experimental/migration`
(`hybrid_program.go`). `renderHybridProgram(catalog, target, fills)`
returns a skeleton when `fills` is nil, and a composed program otherwise.
Nothing outside the package calls it yet; milestone 3 adds the workflow.

- **Admission.** `hybridAdmission` names the sites a hybrid program may
  leave open, and refuses the catalog at the first fact outside the
  scope.
  - A default is admitted on a plain numeric column (no identity, no
    computed column, no typed shape) when it is outside the numeric
    literal scope and outside the expression IR, and passes the grammar
    in the source dialect.
  - A check is admitted when it is outside the expression IR and passes
    the grammar in the source dialect. A check inside the IR stays
    deterministic.
  - Every catalog finding must be the numeric-scope finding of an
    admitted default. Any other finding still refuses the catalog.
- **Skeleton.** The renderer runs in gap mode over the admitted sites.
  The gaps it records must equal the admitted sites exactly, no more and
  no fewer, so the structural gate never exempts a site the renderer
  translated itself. Each gap carries its physical table, its physical
  column or constraint name, and the physical columns its fragment may
  use. A skeleton never executes. Column types for the model's request
  come with the protocol in milestone 3.
- **Composition.** A composed program needs exactly one fill per gap, and
  each fill must pass the grammar for its gap. A refused fill returns a
  `FragmentError` with the gap ID and the refusal code, never the fill's
  text. SMT then renders again with the fills, and requires three things:
  - every fill reached its site;
  - the gaps match the skeleton's;
  - each statement equals the skeleton's statement with its placeholders
    replaced, and `Sites.Compose` over the whole script agrees.

  Every statement passes the program's post-render check in both
  renders. Provenance records each fill's statement, offset and length.
  Outside those spans, every byte is the skeleton's.
- **Defaults name no column.** The grammar now gives a default gap no
  columns in scope, whatever context it receives. PostgreSQL and SQL
  Server refuse a column reference in a column default, and milestone 1's
  engine tests could not see that: they prepared each default as a
  `SELECT` expression. The generator labels a value that uses a column
  as a computed column instead.
- **Native scratch.**
  - The target side accepts a hybrid program only in hybrid mode. It
    renders the program again from the catalog, names and fills, and
    re-checks every fill. Bytes, names, gaps, fills and provenance must
    all match before the lease is taken.
  - The source side installs the reference copy as SMT-rendered
    statements. Each admitted source expression sits verbatim inside
    `DEFAULT (...)` or `CHECK (...)`, and every statement passes the
    program's lexical scan first.
  - Read-back compares the default's presence and the check's
    existence, name and state (enabled, trusted, deferrable) at a gap
    site, but not the expression. The native readers report no columns
    for a check. Every other site is compared as before.
  - The source copy requires the catalog's own names, because the
    verbatim expressions use them, and each statement's body must close
    on its last byte.

**Known limit.** The native PostgreSQL reader stores a check as
`pg_get_constraintdef` text, `CHECK ((...))`, and a default with casts
such as `'-1'::integer`. Neither passes the grammar, so a real
PostgreSQL source with a check outside the IR refuses hybrid admission.
This fails closed, like the deterministic path's own limit there.
Milestone 3 or phase 5 strips the reader's wrapper before admission.

The hermetic tests cover:
- the skeleton and its target context on all nine engine pairs;
- composition on all nine pairs, including restoring the skeleton from
  the provenance spans;
- refused fills with their codes, and missing, extra and unknown fills;
- the admission scope;
- a hybrid program running byte for byte in native scratch, with a
  passing read-back;
- a self-consistent program carrying a refused fill, which only the
  execution boundary's own grammar check can refuse;
- the read-back exemption, which ignores only the expression;
- edited, refused, skeleton and mode-mismatched programs refused before
  the lease;
- the hybrid source copy.

#### Design: hybrid workflow as built

The third milestone adds `PlanHybrid` to `experimental/migration`
(`hybrid_workflow.go`). It is `Plan` with one change: SMT renders the
program, and the translator writes only the fragments at its gaps.

- **Preconditions.** A hybrid run needs native scratch, because only the
  native factory renders and checks a program again before running it.
  It refuses a draft, source DDL input and caller target overrides, since
  the target names are the renderer's own. The catalog must pass
  `hybridAdmission`, or the run stops with `catalog_outside_hybrid_scope`.
- **Disclosure.** The test author's catalog description keeps the
  expressions at admitted sites as written. They passed the fragment
  grammar, so they are one line, with no comments or separators. Every
  other expression is normalized or refused as before.
- **Request.** The translator receives only the gaps it fills. It gets no
  schema description, no name map and no whole-script instructions. Each
  gap carries:
  - its ID and kind;
  - the physical target table and column or constraint;
  - the source expression and both engines;
  - for a default, its own column with source and target types;
  - for a check, every column it may use, with both types.

  The reply schema is strict on both transports. It allows exactly the
  requested gap IDs, one fragment each.
- **Reply.** A reply that is not exactly one fragment per requested gap
  stops the run with `fragment_reply_invalid`. SMT doesn't guess which
  fragment was meant.
- **Corrections.** Each names the gaps to replace, and every other fill
  carries forward:
  - **Refused fragments.** All of them are refused in one pass. The
    attempt records the refusals, and the correction gives each refused
    gap its code and its last fragment. Nothing runs.
  - **Build rejection.** The correction names the gaps whose fills sit in
    the rejected statement.
  - The transport checks a hybrid request on its own terms: gaps only,
    with no schema description and no name map.
  - **Behaviour difference.** The correction names the gaps on the
    failing step's table, with the step's input and both observations.
  - **No gap to name.** If a difference involves no gap, the run stops
    with `no_correctable_evidence`. This covers a structural difference,
    since read-back ignores the expressions at gap sites.
- **Known limit.** A behaviour difference names only the gaps on the
  failing step's table. An effect that crosses tables, such as a child
  default applied by `ON DELETE SET DEFAULT`, is not traced to its gap.
  If the failing table has no gaps the run stops with
  `no_correctable_evidence`; if it has some, the correction asks for
  those instead, which spends budget. Both are safe, because every fill
  still passes the grammar.
- **Unchanged from Plan.** Every translator call counts against the
  attempt budget. Repeated programs stop the run, and selection never
  accepts a regression. A schema with no gaps runs SMT's program without
  a translator call.
- **Evidence.** Bundles move to version 5:
  - `Bundle.Hybrid` marks the run, and the renderer record is kept as for
    deterministic candidates;
  - each attempt records its fills, provenance and refusals;
  - `Report.Gaps` lists every gap with its status. Phase 3 marked every
    gap `unverified`; phase 4's gates now decide it;
  - the Markdown evidence gains a gap section.

  Version 3 and 4 bundles still replay. A build rejection now records
  the rejected statement's position in `Build.Statement`, which the
  correction uses instead of parsing the detail text.
- **Outcome cap.** The suite's own verdict selects attempts. The run's
  outcome is capped at `incomplete` while any gap is unverified, so a
  matched hybrid run stops with `suite_matched` and records `incomplete`.
- **Replay.** It needs no model. It renders the selected attempt again
  from the saved catalog and fills, which re-checks every fill, and
  requires the same bytes, names and provenance. The scratch factory then
  renders and checks the program once more. A bundle whose gap list
  differs from its catalog's skeleton is refused.
- **CLI.** Phase 3 left `smt create --generation hybrid` refusing. Phase
  5 wired it to `PlanHybrid` (decision 10).

The hermetic tests run the workflow end to end with a scripted
translator against the fake native database. They cover:
- a refused fragment, a rejected fragment and a good one, in one run;
- fills carried forward after a fully accepted reply;
- the admitted expressions in the test author's description;
- a schema with no gaps;
- an invalid reply;
- each precondition;
- model-free replay and tampered bundles;
- the strict wire schema on both transports, and a hybrid request sent
  through the real HTTP transport to a local test server.

Stub steps and unit tests pin no-regression selection, repeated-program
detection and which gaps each correction names.

**Phase 3 is done** by its own criterion. The hermetic suite passes, and
no fragment reaches `ExecContext` without passing its grammar at the
execution boundary.

### Phase 4: Gap-focused tests and gates

- Give the test author the gap list and require gap coverage.
- Implement the three gap gates. For today's gap kinds, decision 8
  decides sensitivity from the source instead of an omitted-fragment
  copy.
- Keep independent rejection cases alongside the connected sequence, so
  negative coverage does not shrink with table count. Milestone 1 fixes
  [issue 260](https://github.com/johndauphine/smt/issues/260) and
  [issue 261](https://github.com/johndauphine/smt/issues/261) first.

**Done when** hermetic tests show an unexercised gap and an insensitive
suite each block `verified_for_suite` with a distinct reason.

#### Design: gap-focused tests and gates

Phase 4 ships as one pull request in three milestones, each reviewed.

1. **Connected-mode fixes.** Issues 260 and 261, as decision 7 records.
2. **Gap coverage in the suite.**
   - A hybrid run's test author request lists the gaps by source name:
     ID, kind, table, and the column or check. It never carries a fill,
     so role isolation holds. The HTTP model sends the list only on a test
     author request.
   - The instructions ask for each gap's coverage. A default needs an
     insert into its table that omits the column. A check needs an
     accepted write to its table and a case whose final step breaks that
     check alone.
   - The instructions put a default's coverage ahead of the general
     advice to exercise optional fields: in the connected sequence the
     table's one insert omits the column, and its update can still set
     an explicit value.
   - A connected proposal may add a few independent rejection cases,
     whose IDs start with `reject_`, after its one case per table. The
     prefix is reserved, so a per-table case cannot use it. Each is an
     ordinary case of at most six steps, split off before the per-table
     checks, with its own count limit beside the forty table cases. This
     keeps rejection coverage, check gaps included, when the schema is
     large. A non-hybrid connected run can use them too. A table deeper
     than five parents cannot fit its own setup into six steps, so its
     rejection coverage stays limited.
   - Before freezing, a static review names a gap with no planned
     coverage, by ID only. It spends the ordinary `MaxTestRepairs`
     budget and is never fatal: the gates below have the final say.
3. **Gap gates.** SMT judges every gap from the frozen suite's
   observations.
   - **Exercised** (gate 1). For a default, the source accepted an insert
     into its table that omitted the column. For a check, the source
     accepted a write to its table and rejected a write with a reason
     naming that check.
   - **Sensitive** (gate 3, decision 8). For a default, at least one such
     insert stored a non-NULL value. For a check, the attributed
     rejection is enough.
   - Both are known from the source reference, before any fragment
     exists. A gap that fails either may use the run's one repair
     (decision 9). The test author receives one fixed code and the gap
     IDs, and the suite is frozen and referenced again, with the old one
     kept in `DiscardedSuites`. Afterwards the gap is reported as
     `gap_not_exercised` or `gap_tests_insensitive`, and corrections
     never name it, because its fragment may be right.
   - **Matched** (gate 2). In the selected attempt, every case with an
     action that exercises the gap matched the source. Otherwise the gap
     is reported as `gap_behaviour_differs`.
   - A gap that passes all three is `verified`. Any unverified gap caps
     the outcome below `verified_for_suite`, as phase 3 already does.
     Replay recomputes every gap's status from the saved evidence and
     requires the recorded one.

**As built.** `gap_gates.go` holds the gates as pure functions of the
frozen suite, its source reference and the selected attempt. A default's
inserted row is found by diffing table snapshots, so connected and
independent cases are read the same way. Only references without an
issue count, and a check's accepted write must have changed a row of
its table. A run that stops before judgement keeps `gap_not_judged`,
and one with no rehearsed attempt reports `gap_not_rehearsed`. Build
corrections still name a gap the suite does not cover, because a
fragment that fails to build is wrong whatever the suite covers; only
behaviour corrections skip it. The gap repair keeps the suite it
replaced until the replacement proves better: a replacement that
cannot be proposed or frozen, whose connected scenario fails on the
source, or that leaves at least as many gaps uncovered, is recorded as
discarded (`gap_repair_failed`, `gap_repair_not_better`) and the earlier
suite and its reference come back, so the repair never costs the run.
Scratch, cleanup and catalog failures still stop it. "Better" compares
only the number of uncovered gaps, so a replacement may cover a
different set. The done-criterion is pinned by
`TestUnexercisedAndInsensitiveGapsBlockVerification`: a suite that
matches the source on every case still records `incomplete`, with
`gap_not_exercised` or `gap_tests_insensitive`.

### Phase 5: Qualify

- Run the CRM fixtures through the product path. They contain real gaps:
  computed columns, clock defaults, UUID generators.
- Run public schemas that nobody tuned SMT against, and publish the
  admission rate.
- Run at least two models, one of them local, several times each.
- Follow the unattended rule: report first-attempt passes, automatic
  recoveries and failures separately.

**Done when** the feature matrix records, per direction: gaps found, gaps
verified, gaps unverified with reasons, and translator calls.

#### Phase 5, milestone 4: widen the typed scope (design)

The admission baseline admitted 0 of 18 untuned directions. Two facts
stop every run before any model call:

- Most non-numeric columns fall outside the compiler's typed scope. SMT
  rebuilds the source scratch tables from allowlisted shapes with binary
  collations, and the cross-engine pair rule refuses `varchar(n)` and text
  keys because the engines measure length and compare text differently.
- Clock, UUID and string defaults are admitted only on plain numeric
  columns.

Widening either alone admits nothing. CRM and Sakila still stop on their
defaults if every type is admitted. So M4 lands in four reviewed
increments, re-measuring after each.

**A. Collation-neutral text.**

- Admit `varchar(n)`, `nvarchar(n)`, PostgreSQL `varchar(n)` and `text`,
  and MySQL `varchar(n)` and the `text` tiers, under any collation the
  catalog reports. Fixed-width `char` and `nchar` stay out, because of
  padding.
- Test values for these columns use only the neutral alphabet `[a-z0-9]`,
  at most the declared length (and at most 4096). The protocol refuses
  any other value, as it refuses out-of-range numbers today.
- Under that alphabet, every collation on all three engines agrees on
  equality, uniqueness and foreign-key matching. That holds for binary,
  case-insensitive, accent-insensitive, `PAD SPACE` and `NO PAD`
  collations alike.
- Each character is also one byte, one UTF-16 unit and one code point.
  Declared lengths then share a unit across engines.
- So the scratch rebuild keeps its binary collation, and the pair rule
  admits these columns, keys included, across engines.
- Collations can still disagree where a predicate compares a column with
  a literal. A CHECK, filtered index or default that pairs a
  neutral-text column with a string literal outside the alphabet keeps
  the table outside scope. New gap reason:
  `text_literal_outside_neutral_alphabet`.

**B. Generated and literal defaults on typed columns.**

- A default inside the expression IR is rendered deterministically: a
  clock, a UUID generator, or a literal in the typed domain.
- A default outside the IR becomes a hybrid gap site, as numeric defaults
  are today.
- When a case omits a column whose default is nondeterministic (clock or
  UUID), SMT checks only that the stored value is present and well typed.
  It does not compare that value across engines.
- Literal defaults are compared exactly.
- This removes `typed_default_or_identity_requires_adapter` and most of
  `default_expression_outside_numeric_scope`.
- As implemented, the scope is narrower: a typed default outside the IR
  stays a catalog gap rather than a hybrid gap site, whole-script runs
  report typed defaults as gaps, and a clock column is masked in every
  snapshot, supplied values included.

**Booleans.** Added after increment B measured the lab schemas: every CRM
table holds a boolean. A `boolean` value kind covers PostgreSQL
`boolean`, SQL Server `bit` and MySQL `tinyint(1)`, compared by value,
with `true` and `false` literal defaults.

*As implemented:* only a signed MySQL `tinyint(1)` is boolean; an
unsigned one stays numeric. Defaults are `true`/`false` on PostgreSQL
and `0`/`1` on SQL Server and MySQL. Snapshots read a boolean as the
text `true` or `false`; any other integer a MySQL `tinyint(1)` holds
reads as itself, so it fails the comparison rather than passing for
true.

**C. Offset timestamps.** (after booleans)

- A new value kind, `offset_timestamp`: ISO 8601 with an explicit
  offset, compared as an instant at the column's fractional scale.
- Covers PostgreSQL `timestamptz(p)` and SQL Server `datetimeoffset(p)`.
- MySQL `TIMESTAMP` stays out, because it depends on the session time
  zone. Pairs whose target would hold such a column in MySQL stay refused.

*As implemented:*

- **Precision:** scales 0 to 6 only. SQL Server `datetimeoffset(7)` stays
  a gap.
- **Values:** test values carry `Z` or an explicit `±HH:MM` offset of
  at most ±14:00, and must fall in years 0001 to 9999 in UTC.
- **Snapshots:** they read the instant as UTC wall-clock time. On
  PostgreSQL that is `AT TIME ZONE 'UTC'`; on SQL Server it is
  `SWITCHOFFSET` to `+00:00`. Comparison is therefore independent of the
  session zone. SQL Server's stored offset is not compared.
- **Defaults:** every default on an offset column, clocks included, stays
  a catalog gap. The production expression renderer turns a PostgreSQL
  `now()` default into SQL Server `SYSDATETIME()`. On a `datetimeoffset`
  column that is local wall-clock time tagged `+00:00`, so the labels
  could not verify the instant.

**D. UUIDs.**

- A new value kind, `uuid`: lowercase 8-4-4-4-12, compared by value.
- Covers PostgreSQL `uuid` and SQL Server `uniqueidentifier`. MySQL
  holds it in the renderer's mapping (`char(36)` or `binary(16)`).
- Comparison is by equality only, so the engines' different UUID sort
  orders do not matter.

Each increment adds hermetic tests on all three engines. It also updates
the catalog gap reasons, re-runs the lab sweep and records the new
admission rate next to the baseline. Every column the compiler cannot
type and compare remains a catalog gap. Inheritance, triggers,
non-plain tables, untrusted constraints and the remaining column features
stay out of M4.

### Phase 6: Product readiness

- Update the operator guide, feature matrix, CLI reference and changelog.
- Qualify the executable on the full CRM and retain the test-only harness
  until its coverage is matched (decision 11).
- Default configured `auto` to hybrid (decision 11) and enforce
  preview-only use of the deprecated `--apply-suggested` (decision 12).

## Engineering standards for all phases

These apply to every new file, so the new code does not repeat the
problems the review found in the current package.

- **Structure.** Put engine-specific behaviour behind one adapter
  interface per engine. No new `engine == "..."` branches in shared code.
- **Documentation.** Every exported symbol has a doc comment. Each file
  starts with a comment that says what it owns and what it must never do.
- **Logging.** Log each stage, gap and decision through `internal/logging`
  at debug level, with gap IDs and digests. Never log fragments, schema
  names or database messages unless the operator opts in.
- **Errors.** Keep safe fixed codes, but list every code with its meaning
  and remedy in one documented registry.

## How success is measured

| Measure | Target |
| --- | --- |
| Translator calls for a schema with no gaps | Zero |
| Admission rate on untuned public schemas | Published; higher than whole-script mode on the same schemas |
| Gaps verified, of gaps found | Published per direction |
| Seeded defects caught by frozen suites | Published; no release claim without it |
| First-attempt, recovered and failed directions | Reported separately, unattended |
| Engine-specific branches in shared code | Fewer than today, not more |

## Risks and open questions

- **The fragment grammar is still a parser.** It is much smaller than a
  statement grammar, but it is the new security boundary and needs the
  same fuzzing and differential tests.
- **The renderer can be wrong without raising a gap.** Phase 1 exists to
  catch that. It may surface renderer bugs that have to be fixed first.
- **Some behaviour is invisible to insert, update and delete tests.**
  Examples are index filters that only affect uniqueness in rare states,
  and collation. These stay reported as unverified scope.
- **The omitted-fragment check doubles target builds per gap kind.** Bound
  it to one extra copy per run, not one per gap.
- **Unknown types change test bindings.** A type the test compiler cannot
  bind makes its column unobservable. Report it and do not guess.
- **Cost.** Gap-free schemas cost one test-author call. Schemas with gaps
  add one translator call per attempt, with a much smaller reply than a
  whole script.

## Out of scope

Applying a verified script to a real target, `sync` and drift, functions
and triggers, data movement, and DMT integration. Each needs its own
decision.
