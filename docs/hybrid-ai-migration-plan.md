# Hybrid AI migration plan

**Proposal · 19 December 2026 · decision 1 approved, decisions 2–5 pending**

This plan changes what the model is asked to do in the experimental AI
migration path. The deterministic renderer writes every part of the target
DDL it can already write. The model translates only the parts the renderer
refuses. The AI-written tests, run against the source, decide whether those
parts are right.

It follows the architecture review in
[issue 264](https://github.com/johndauphine/smt/issues/264). Nothing here is
implemented. The owner approved hybrid as a new mode (decision 1) on
19 December 2026. Work starts once decision 2, the scratch-policy amendment,
is also made, because phase 0 depends on it. See the
[owner decisions](#owner-decisions-needed-first) and the
[decision log](#decision-log).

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

These reverse or amend settled decisions. They are not implementation
details and are not mine to make.

| # | Decision | Recommendation | Status |
| --- | --- | --- | --- |
| 1 | The design record says "AI authors the entire candidate and every replacement" and excludes hybrids. Hybrid mode supersedes that for its own path. | Approve for a new mode. Leave the record's text in place and add a dated note that links here. | **Approved** 19 December 2026 |
| 2 | The scratch policy in `CLAUDE.md` and `AGENTS.md` permits only "the exact bytes of a complete candidate parsed and validated". A hybrid candidate is composed by SMT from deterministic bytes plus validated model fragments. | Amend the policy in a reviewed change before any fragment reaches a database. Keep scratch-only execution, attestation, consent and replay unchanged. | Pending. Blocks phase 0. |
| 3 | What happens to whole-script mode. | Keep it as an explicit research mode (`generation: ai`). Do not change what `auto` selects until hybrid has passed [phase 5](#phase-5-qualify). | Pending |
| 4 | Whether `--apply-suggested` keeps writing unverified AI expressions into a production plan. | Keep it unchanged for now. Decide its fate after phase 5, when a verified alternative exists. | Pending |
| 5 | Whether a verified hybrid script may ever be applied to a real target. | Out of scope. The design record already makes apply a separate milestone. | Pending |

### Decision log

**Decision 1 · approved · 19 December 2026.** The owner approved hybrid as
a new generation mode. In that mode the deterministic renderer writes all
the target DDL it can, and the model writes only the fragments for gaps
the renderer refuses. This sets aside the design record's rule that AI
authors the entire candidate, for hybrid mode only. The rule still governs
whole-script mode, which is unchanged. The approval does not amend the
scratch policy (decision 2) and does not decide what `auto` selects
(decision 3). The design record carries a dated note that points here.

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
   test that observes the stored value.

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

- Record the owner decisions above.
- Amend the scratch policy text in `CLAUDE.md` and `AGENTS.md`.
- Add `hybrid` to `GenerationMode` and to `ResolveSelection`, refused
  until phase 3 lands.

**Done when** the policy change is reviewed and merged, and existing
selection tests pass unchanged.

### Phase 1: Verify any candidate

Make the behavioural harness independent of who wrote the script. This is
useful on its own: it tests the deterministic renderer against the source.

- Add a `Verify` entry point beside `Plan` and `Replay`. It takes a
  candidate from a trusted author and runs test authoring, reference
  capture, build, comparison and replay. No translator role.
- Use the deterministic renderer's same-dialect output for the source
  copy.
- Add a CLI form that verifies deterministic output for the configured
  pair.

**Done when** all nine directions verify the survey schema using
deterministic output with zero translator calls, and a seeded renderer
defect (wrong identity seed) is caught.

### Phase 2: Gaps in the renderer

- Define `Gap` and a gap-collecting render mode for all three targets.
- Generalise the existing expression overrides
  (`cloneTableForExpressionSplice`) to every gap kind and target.
- With no overrides, output must be byte-identical to today's, so
  `RendererVersion` does not change.

**Done when** golden tests show unchanged default output, and unit tests
cover collection and override for each gap kind on each target.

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

### Phase 4: Gap-focused tests and gates

- Give the test author the gap list and require gap coverage.
- Implement the three gap gates, including the omitted-fragment copy.
- Keep independent rejection cases alongside the connected sequence, so
  negative coverage does not shrink with table count
  ([issue 261](https://github.com/johndauphine/smt/issues/261) and
  [issue 260](https://github.com/johndauphine/smt/issues/260) should be
  fixed first).

**Done when** hermetic tests show an unexercised gap and an insensitive
suite each block `verified_for_suite` with a distinct reason.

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

### Phase 6: Product readiness

- Update the operator guide, feature matrix, CLI reference and changelog.
- Retire the test-only CRM harness.
- Decide the remaining owner questions: what `auto` selects, and the fate
  of `--apply-suggested`.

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
