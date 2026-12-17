# AI-first schema translation and behavioral verification in SMT

**Implementation handoff · 16 December 2026 · Engine qualification remains pending**

## Start here in a new Codex or Claude session

The owner wants one SMT workflow for **any supported pair of relational engines**. Give AI two independent jobs. One call writes the complete target DDL. Another designs tests from the source schema without seeing the translation. SMT executes those tests on isolated copies of both engines, compares what actually happened and gives the DDL author evidence to correct its work. Keep the tests fixed. Deliver a proposed script and an exception report a person can evaluate without having to execute the SQL themselves.

This is a design for a future implementation project. This document changes no permissions or runtime behavior. Read [AGENTS.md](../AGENTS.md), [CLAUDE.md](../CLAUDE.md), [the CLI contract](cli.md), [public DDL API](public-ddl-api.md), [v1 compatibility](v1-compatibility.md) and [apply recovery](apply-recovery.md) before writing code. The handoff lives on `main`. Inspect local changes before switching branches. Use a dedicated topic branch for implementation.

**First task when implementation is authorized.** Build the end-to-end flow in memory with two scripted model clients and fake engine sessions. Use the [worked example](#worked-example-and-first-regression) below plus a second test with the roles of two engines reversed. Prove independence, fixed tests, feedback, selection and zero production writes before connecting a model or database. Follow the [delivery sequence](#delivery-sequence-and-acceptance-gates). Do not start by putting a model call into the table renderer.

**Default selection.** When AI is configured for migration, ordinary `smt create` should use AI automatically. With no migration AI configuration, continue using deterministic DDL. Design around increasingly capable, readily available models. Move translation decisions, edge-case discovery and corrections into those models. Keep the permanent Go code focused on engine access, trustworthy evidence, safety and repeatability. Adding a model should not require a renderer change.

**Navigation** · [Selection and YAML](#operator-experience) · [DMT configuration](#who-supplies-ai-configuration) · [Go API](#library-architecture) · [Workflow](#plan-rehearse-correct) · [Test format](#test-contract-and-scoring) · [Isolation](#isolation-safety-and-portability) · [Evidence](#report-replay-and-future-application) · [Repo map](#source-map-for-the-next-session) · [Milestones](#delivery-sequence-and-acceptance-gates)

### What is settled

- AI authors the entire candidate and every replacement. AI also generates the behavioral test plan. Neither a deterministic translation nor a list of known mistakes is supplied to either initial request. Existing mechanical checks remain independent safeguards.
- The source engine supplies expected behavior. SMT validates, executes, scores and reports deterministically. No AI judges its own answers. No hand patches, test-specific conversion rules, modified application writes or input adapters.
- One SMT executable with built-in drivers. Use a configured hosted provider or a local inference server such as LM Studio. No local database installation, helper executable, Python or Docker requirement for operators. Docker remains useful for development and CI.
- Schema only. Work from source metadata. Use synthetic data in scratch environments. Keep real source data and the intended deployment target out of rehearsal. Preserve existing deterministic commands and library users, including DMT.
- The same workflow must work regardless of which relational driver is source or target. Current CLI scope is all nine ordered combinations of SQL Server, PostgreSQL and MySQL, including same-engine migrations. New engines join through capabilities. One successful direction never qualifies its reverse.

### Proposed choices to validate during implementation

Start with a configuration-selected, create-only workflow for an empty destination. Default to ordinary DDL. Add narrowly constrained database functions and triggers as a separate capability. Prefer an administrator-provisioned scratch database per engine with isolated run spaces where supported. Use separate pre-created slots if the database is the isolation unit. Scratch topology is still open. Keep the backend replaceable.

The first release produces proposals, verification evidence and offline reports. Applying a saved plan is a separate milestone requiring an explicit product and safety decision. No automatic deployment, data movement, sync, destructive evolution, TUI integration or changes to DMT in the first project. Model rankings, vendor sweeps, cost comparisons, hybrid patch competitions and experimental input conversions stay in SMT Bench.

**Resolve the existing policy explicitly.** The current repository guides reserve executable DDL for deterministic Go code. Before enabling AI-authored SQL execution even in rehearsal, reconcile that rule with the owner-approved new mode in a reviewed, narrowly scoped policy change to both guides and the relevant contract docs. Cover automatic selection after configuration, library entry point, scratch-only boundary and separate future apply decision. Keep existing paths protected. Until then, work on contracts, mock runs, static checking and inert proposals. The experimental single-expression suggestion path does not authorize arbitrary model SQL.

## Operator experience

The [experimental operator guide](experimental-ai-migration.md) describes the current forms and independent trust inputs for these commands. Existing deterministic `smt create --apply` renders again within its own invocation. It does not read the previously reviewed `schema.sql`. Preserve that contract for deterministic users.

```sh
smt -c migration.yaml create                 # auto-select by configuration
smt -c migration.yaml create --allow-cloud   # permit disclosure for configured remote roles
smt -c migration.yaml create --draft-only    # AI proposal only, no scratch writes
smt -c migration.yaml ai report --run RUN_ID # read saved evidence without any network calls
smt -c migration.yaml ai replay --run RUN_ID # new scratch evidence, no model calls
```

Proposed mode resolution for `create`, before opening pools or resolving model credentials.

| Requested generation | Effective migration AI configuration | Action |
|---|---|---|
| Omitted or `auto` | Absent | Existing deterministic flow, including ordinary `--apply`. |
| Omitted or `auto` | Valid | Run the full AI flow. No extra AI command required. |
| `ai` | Valid | Require the AI flow. |
| `ai` with no client, or `auto` with partial or invalid AI details | Incomplete | Configuration error with a remedy. Never silently substitute a renderer. |
| Explicit `deterministic` | Absent or well-formed | Honor the pin. Print which mode won if AI details are present. Do not resolve generation clients. |

One `ai_migration.provider` alias (including an explicit reference to the caller's default) is sufficient for both jobs. A single role alias can supply both, with role-specific entries overriding the shared alias. Use independent sessions. Treat an empty or malformed migration block as an error. An API key sitting in a secrets file or a legacy `ai_review` setting alone must not authorize schema disclosure or change existing jobs. For a library call, configured generation clients are the equivalent signal. An explicit deterministic pin in an older config must be changed to `auto` or omitted to use AI. Update generated examples and the wizard accordingly.

Add an optional `--generation auto|ai|deterministic` override for this command only. Keep the raw setting until the resolver runs. A missing mode is currently filled with `deterministic` in configuration loading. Preserve the distinction through profiles and serialization. Reject AI generation with `--apply`, `--apply-suggested`, enabled legacy review/diagnosis, non-legacy fidelity or lossy fallback settings. Explain the conflicting setting before contacting any engine. No new generation path for sync, drift or existing deterministic Go entry points.

Use familiar `source`, `target` and `migration` settings. Resolve the ordered engine pair, schemas, table filters, target version and mandatory capabilities first. A normal plan requires both scratch connections. If either is missing, fail before a billable call and explain how to request a draft. Draft mode still requests both AI outputs, validates them statically and records which checks did not run. No default fallback from a failed rehearsal to a draft. Require the same cloud permission for a remote draft.

Example of **new** YAML alongside the existing source and target settings, here using MySQL as source and PostgreSQL as target. Aliases identify entries under `ai.providers` in the caller's secrets store. Database connection details belong in the caller's connection configuration. The scratch references below are proposed named entries, separate from production connections.

```yaml
ai_migration:
  translator: {provider: local-translator, reasoning: "off"}
  test_author: {provider: hosted-tester, reasoning: low}
  max_output_tokens: 8192
  max_attempts: 3
  ddl_policy: plain
  scratch:
    source: mysql-lab
    target: pg-lab
  connections:
    mysql-lab:
      type: mysql
      host: lab.example.invalid
      port: 3306
      database: smt_slot_a
      user: smt_rehearsal
      password: ${env:LAB_SOURCE_PASSWORD}
    pg-lab:
      type: postgres
      host: lab.example.invalid
      port: 5432
      database: smt_lab
      schema: smt_slot_b
      user: smt_rehearsal
      password: ${env:LAB_TARGET_PASSWORD}
```

Use the existing connection types, TLS verification and secret expansion conventions. Validate the block when the command uses it. Reject unknown fields, incompatible options and unresolved aliases before any external calls. Report the chosen mode, reason, roles and disclosure scope. Reuse `--out` only for the selected, verified SQL. Preserve a pre-existing output on every other outcome. Drafts and partial candidates have distinct artifacts under the run directory.

## Who supplies AI configuration?

**The process invoking the library owns configuration.** Both roles can use a single model with separate, stateless request contexts or entirely different providers. Configuration is per request, never a process-global mutable default.

| Caller | Configuration owner | Integration point |
|---|---|---|
| SMT CLI | SMT loads the selected file/profile and resolves named providers through `internal/secrets`. Default `~/.secrets/smt-config.yaml`, override `SMT_SECRETS_FILE`. | Construct two clients, a read-only catalog reader, scratch factories, disclosure consent, limits and an artifact sink. |
| DMT as a Go caller | DMT resolves its own providers. Default `~/.secrets/dmt-config.yaml`, override `DMT_SECRETS_FILE`. No second SMT secrets file. | Later, DMT supplies clients and resources explicitly for a single, schema-wide planning call before transfer. |
| Bench or another application | The host may inject live clients, recorded responses or fakes. | Same Go API and evaluator. Bench keeps Docker, benchmark fixtures and historical experiment reports. |

At handoff DMT pins `github.com/johndauphine/smt v1.4.0`. Its `internal/smtddl/renderer.go` adapts individual tables and side objects for `smt/schema`. `internal/driver/deterministic_mapper.go` delegates rendering there. These calls involve no SMT AI configuration. Leave them deterministic. DMT's own AI settings for other tasks are not consent to send schema data.

For later DMT adoption, bump the SMT module only after the new API is available. Add a separate adapter for the full dependency graph, including identity options absent from today's per-table request. DMT should explicitly choose AI schema planning, select its two provider names, resolve credentials once and pass ready clients or use an exported client constructor with caller-supplied options. Never import SMT internals, look up the user's home directory from the library, shell out to `smt` or infer settings from ambient keys. A missing dependency returns a typed error. No silent fallback or duplicate charge on resume.

DMT owns transfer and often delays constraints and indexes. A verified complete script cannot be split, reordered or stripped of constraints and still claim the same verification. First support planning and report consumption. Before any DMT execution support, separately rehearse its actual execution order, explicit identity loading and sequence reconciliation. Never apply the schema twice or let AI author data-transfer steps.

## Library architecture

Put the reusable workflow in the SMT Go module. Expose a small versioned experimental facade such as `github.com/johndauphine/smt/experimental/migration`. Give it public value types, explicit dependencies and stable JSON fixtures before wider adoption. No internal Go types in public signatures. Do not add provider settings to `schema.Request` or change `schema.Renderer`. Avoid separate implementations of the workflow in the CLI, DMT and Bench.

Suggested API sketch, with names subject to normal Go review. The library owns the request protocol, scoring, correction budget and artifact format. The host owns I/O permissions and resource lifetimes.

```go
type Model interface {
    Generate(context.Context, ModelRequest) (ModelResponse, error)
}

type Dependencies struct {
    Translator Model
    TestAuthor Model
    Source     CatalogReader
    Scratch    ScratchFactory
    Artifacts  ArtifactStore
}

func Plan(ctx context.Context, req Request, deps Dependencies) (Result, error)
func Replay(ctx context.Context, saved Bundle, deps ReplayDependencies) (Result, error)
```

- `Request` carries the effective mode, source selection, target descriptor, declared capabilities, safety policy, model budgets, permitted destinations and operation. Use one shared resolver for the CLI and new API. Deterministic selection delegates to the existing flow without constructing AI clients. The AI path requires both roles after resolution.
- `CatalogReader` exposes a read-only metadata operation. Accept a validated caller-supplied snapshot through an implementation of that interface. Include provenance and distinguish a live read from an imported description. No production writer in `Dependencies`. `ScratchFactory` supplies restricted per-run resources to SMT's engine adapters. `ReplayDependencies` has no model fields.
- `ModelRequest` carries a role, versioned instructions, separated data, reply type and limits. `ModelResponse` has exact bytes, model identity, finish reason, usage, latency and a safe failure class. Neither type carries credentials. A client may close over a key. No shared conversation, memory, tools or retrieval. Keep role inputs immutable and copy byte slices before handing them out.
- `Result` identifies the run, all attempt outcomes, selected index if any, coverage, differences, issues, safety status and artifact digests. Return partial evidence with typed errors on interrupted or blocked work. A match is scoped to a concrete plan and environment.
- Suggested internal packages under `internal/aimigration/` are `catalog`, `probe`, `engine`, `policy`, `evaluate`, `workflow`, `provider` and `artifact`. Keep lower layers independent of CLI configuration and process globals. The CLI passes cancellation through every step. A fake clock, scripted models and fake sessions must suffice to test the workflow.

**Dependency direction.** Bench already depends on SMT. SMT cannot import `smt-bench/internal/...`. Bring the reusable designs and contract tests into SMT, then have Bench call the new facade in a separately authorized change. Preserve its historical runners for old results. Use the local Go workspace for parity tests, then a published dependency for independent builds. No circular dependencies, permanent local `replace` paths or runtime dependence on a sibling repository.

### Engine capability model

Compose a source adapter and a target adapter using canonical names from `driver.Get` and `driver.Canonicalize`. Extend via optional interfaces or a parallel registry. Do not break implementations of `driver.Driver`, `Reader` or `Writer`. Keep the engine-specific code in adapters. Avoid a translation matrix implemented as a switch over pairs.

| Adapter responsibility | Required contract |
|---|---|
| Describe | Inspect metadata, engine version, settings, limits, supported feature set and effective namespace. Produce an ordered catalog and a deterministic source-native schema description. |
| Reproduce | Create an empty scratch copy in the **source** dialect, re-read it and prove fidelity to the selected source catalog. |
| Constrain | Supply the **target** dialect vocabulary, supported operations, statement parser, object scope validator, expression policy and read-back checks. |
| Execute | Lease, reset and release an isolated space, compile typed test actions for the local dialect, execute with time limits, snapshot rows and effects, record warnings and native errors. |
| Interpret | Decode exact typed observations, classify native failures, validate session settings, return explicit unknowns. Cross-engine comparison and attempt selection stay in common Go code. |

Reuse `driver.Dialect` for quoting, qualification and placeholders. Use `driver.NormalizeIdentifier` and `driver.CheckIdentifierCollisions`, supplementing them with the actual server's case-folding, length, namespace and collation checks. Freeze a bijective logical-to-physical name map, including constraints and indexes. Do not infer the mapping by lowercasing or by position. Fail on ambiguity, truncation, shadowing, duplicate or missing objects.

Resolve capabilities for each role, server version, DDL policy, logical action and requested column type before model use. A source feature that cannot be cloned, a missing target validator or an unobservable result gets a named gap. Never replace it with a permissive check or assume a public renderer capability implies live verification. Report a blocked pair or explicitly unverified scope. Adding the next database should require engine support and conformance tests, without writing bespoke translation templates for every existing engine.

| Current engine | Details the adapter must preserve or explicitly report | Isolation starting point |
|---|---|---|
| SQL Server | Declared identity seed and increment, computed definitions, default and check expressions, ordered keys, enabled/trusted state, compatibility level, collation and relevant session options. | Administrator-created empty database, designated schema and restricted database user. Resolve unqualified objects only to the leased schema. Guard against fallback to `dbo`. |
| PostgreSQL | Identity mode and sequence options, serial versus identity, generated expressions, constraints and validation, collation, timezone and precision. | Dedicated lab database with an empty schema per lease. Pin and verify search path on a dedicated session. Exclude unrelated writable namespaces. |
| MySQL | Signedness, exact declarations, auto-increment semantics, SQL mode, charset, collation, storage engine, case rules, warnings and actual constraint enforcement. | A schema is a database here. Lease a pre-created empty database slot. DDL may commit implicitly. Verify cleanup explicitly. Do not depend on transaction rollback for DDL. |

Prefer native metadata and exact input types over a lossy common type. Preserve the declared generator options separately from current counters. Some engines cannot recover the original initial value after use. Flag that uncertainty. Do not infer it from existing rows. Capture relevant server/session settings directly because a reader may expose incomplete context. Record versions and configuration in evidence. Require independently isolated source and target leases even for the same engine.

### Catalog and source fidelity

1. Use the existing source-only connection path. Apply include/exclude filters once. Load columns, primary keys, indexes, unique keys, foreign keys with actions and order, and check constraints. Include generated definitions, defaults, nullability and type modifiers. Resolve referenced objects inside the declared scope. Block missing dependencies with their names. Preserve cycles for a supported deferred constraint phase or report them unsupported.
2. Supplement missing facts with schema-scoped catalog queries. For example, SQL Server `loadColumns` reads `IsIdentity`. Query `sys.identity_columns` for `seed_value` and `increment_value` as exact values. PostgreSQL and MySQL readers also reduce generation information to booleans in places. Keep additional facts in a versioned verification catalog so legacy snapshots, manifests and renderer fingerprints are unaffected.
3. Generate a stable source-native schema description from that catalog for both model requests. Use native definitions or a trusted same-engine serializer for scratch reproduction. Do not ask the target translator to invent the reference schema. Never execute arbitrary SQL copied from metadata. Validate even source expressions, dependencies and function references against the source sandbox. Unsupported triggers, UDFs, collations, computed columns or other semantics stay visible and block full verification.
4. Reinspect each empty source copy. Compare the declared semantics against the original, accounting only for recorded physical namespace substitutions. Check versions and session settings. Exclude row statistics, volatile counters, credentials and connection details. If the copy differs, stop before judging the candidate. Recheck the source fingerprint at the end of a live run. Drift invalidates the run.

## Plan, rehearse, correct

1. **Preflight.** Resolve mode and capabilities, limits, scratch identity, disclosure consent and source scope. Allocate a private run directory and record configuration hashes. Bound cost before sending anything. No live target connection.
2. **Ask independently.** Use the same immutable source description in two fresh contexts. Provide the translator with target capabilities and the permitted name map. Order or concurrency must not affect inputs. The translator returns a complete, ordered, native target DDL script for an empty namespace. It may choose its own valid target representation within the supported contract. The test author gets the source, target engine identity, action grammar and coverage objective only. It gets no candidate, deterministic output, past results, examples of known bugs or answer key. A shared model still gets two independent calls.
3. **Validate and freeze tests.** Declare the required tables, operations and coverage before testing or feedback. Screen structured cases, add separately labelled generic controls, record omissions and freeze that scope with the suite, action semantics, bindings and comparison policy. Check that valid ordinary writes exercise every required table and operation and report column, relationship and rejection coverage. A test author may repair malformed plans using only format or catalog errors within a separately bounded pre-freeze budget. Default to one proposal and zero repairs. Never show it translation feedback. Once frozen, any test or scope change creates a new run. No scored suite means no verified candidate.
4. **Establish the reference.** Execute each case twice from independent fresh source states. Require agreement on setup, affected rows, final results and classifications. Save fixed reference observations keyed by case ID and content hash. No expected result comes from the model. Never train the translator on unstable outcomes.
5. **Rehearse each candidate.** Check the entire script against the target policy before execution. Run the exact accepted statement bytes in order on an empty scratch target. Inspect the resulting catalog before testing. Verify structural requirements independently of behavioral scores. Then execute the same frozen actions from clean states. No corrections to generated SQL or test inputs by the harness.
6. **Return evidence.** If correctable errors remain, give the translator the source description, its previous full script and a bounded structured diff. Ask it for a complete replacement. Include safe policy codes, statement positions, affected objects, synthetic inputs and observed differences. Never prescribe a fix, send credentials, raw driver messages, hidden checks, entire database dumps or the complete suite. Revalidate every replacement as untrusted input.
7. **Select and replay.** Stop on full success, exhausted budget, a repeated identical candidate or a terminal failure. Select by the rules below. Rehearse the winner again from clean state without AI and compare per-case outcomes and catalog fingerprints. Preserve the evidence even on failure. Print exceptions first. A proposal does not authorize deployment.

The translator should reason about interactions across tables. One request per **schema**, with dependencies, is the first implementation. If the context limit is exceeded, refuse with measured size and scope advice. Later support dependency-connected groups, a global naming and constraint pass, and a full assembled replay. Never silently truncate the source or claim coverage for omitted tables.

## Test contract and scoring

Ask the test author to explore each table and column, successful and rejected operations, changes to existing rows and relationships among tables. Require a distinct concrete scenario for each risk it identifies. Encourage boundary cases without listing known fixture failures. Ship the general instructions with SMT. Future models may critique a proposed suite for missing coverage before freeze. The operator should never need to write custom tests per migration.

Start with Bench's version-one JSON shape. Protocol and prompt versions live in the enclosing manifest. Examples below are for implementers and regression tests only. Keep them out of production discovery prompts.

```json
{
  "cases": [
    {
      "id": "route_explicit_identity",
      "steps": [
        {"op": "insert", "table": "Route", "values": {"RouteID": 100, "IsActive": 1}}
      ]
    },
    {
      "id": "child_with_generated_parent",
      "steps": [
        {"op": "insert", "table": "Route", "values": {}},
        {"op": "insert", "table": "Stop", "values": {
          "RouteID": {"from": "Route", "column": "RouteID"},
          "StopNo": 1, "Cost": 12.345
        }}
      ]
    }
  ]
}
```

### Validate and compile

- Baseline bounds per plan are 64 KiB UTF-8 JSON, 1–40 cases, 1–6 writes per case, unique lowercase snake-case IDs of at most 64 bytes. Reject duplicate JSON keys, unknown fields, raw SQL, executable expressions, predicted answers and malformed envelopes. Enforce byte, depth, numeric, statement, row and time limits before allocation or execution.
- Bind tables and columns to the frozen catalog. Resolve unqualified names only if unambiguous. An insert requires `values` and permits an empty object for defaults. Update requires nonempty `values` and `where`. Delete requires nonempty `where` only. Predicates are conjunctions of equality or null tests. Require a matching row for updates and deletes. No unconstrained mutations.
- Start with exact integers, plain decimals, null, omission and references to a column in exactly one earlier inserted row. Check cardinality at runtime as well as statically. Support generated keys without guessing them. Preserve the distinction between omission, explicit null and an empty string. Extend the tagged value grammar for strings, Unicode, bytes, booleans, dates, times, time zones and explicit driver bindings. Unsupported values never become approximations.
- Compile logical actions separately for each engine. Use catalog-quoted identifiers and native bound parameters where the test specifies a binding. Preserve the input representation. A decimal literal and a driver-bound integer exercise different semantics. Use a tightly checked literal grammar for literal tests. Never pre-round, trim or convert to manufacture agreement. Record wire type, literal form and mapping. No AI-generated test SQL goes to a driver.
- Deduplicate on canonical operations and typed inputs across labels. Keep the first case and explain all exclusions. Reject a broken envelope outright. Record invalid individual cases and blocked features separately. Require a nonempty AI suite. Controls alone cannot substitute for it. Freeze ordered canonical JSON, paired action digests, schema and coverage before corrections. Compare by ID **and** action hash.

### Execute and judge

Each case begins empty. For multi-step cases, run the prefix as a separate control from the same initial state. Repeat the entire case in another fresh state. Prior steps must succeed and have equivalent visible effects. Confirm normal inserts actually create rows. Zero affected rows, failed or ambiguous setup, missing parents or a failed observation never earn a match. A rejected positive control on the target is itself a discrepancy. Mark dependent actions unverified.

Compare all affected tables, including cascade effects. Compare column identity, row counts and sorted row multisets retaining duplicates, exact values, nulls, generated keys and observable effects of each action. Do not rely on backend row order. Use exact decimal representations, lossless bytes and explicit temporal precision and zone policies. Raw data stays in private evidence. For rejections record the failing step, native code, semantic category, affected object when known and any unintended state changes. Use savepoints or equivalent checked recovery where supported. If a failed transaction prevents inspection, label that aspect unverified. Never infer no change from missing observations.

| Source and target observations | Verdict |
|---|---|
| Both accept and effects agree | Matched acceptance |
| Both accept, values or effects differ | Stored-value or effect mismatch |
| Source accepts, target rejects | Lost valid write |
| Source rejects, target accepts | Invalid write admitted |
| Both reject at the same step for the same verified logical reason, including the constraint or object where relevant, and their observable effects and resulting data agree | Matched rejection |
| Both reject with known differences in step or logical reason | Rejection mismatch |
| Both reject for the same verified logical reason but observable effects or resulting data differ | Stored-value or effect mismatch |
| Inconsistent source, unknown cause, failed setup, missing observation | Unverified with reason |
| Transport, permissions, cancellation, timeout, cleanup or invalid environment | Operational failure, never a semantic rejection |

Historical discovery counted any two recognized rejections as a match. The proposed scorer strengthens this. Version it. Keep a historical comparison mode in Bench. Use driver-native errors and a small common taxonomy such as null, range, identity, unique, foreign key and check. Unknowns stay visible. No matching arbitrary message text or hardcoding a fixture ID. Two SQL Server errors, 339 and 8102, were previously unclassified. They are useful adapter regression examples.

Record proposed, excluded, duplicate, eligible, verified-source, scored, matched, different and unverified counts plus their case IDs. Enforce `proposed = excluded + eligible`, with duplicates a subset of excluded, `eligible = scored + unverified` and `scored = matched + different`. Keep setup controls, static checks and independent holdouts out of that denominator. Show per-table and per-column coverage, operation, constraint, positive and negative test gaps. A passing percentage never cancels a coverage gap.

### Feedback and winner selection

Default to one test-author response and up to three DDL responses total, including the first. Use a configurable 8,192 output tokens per response including reasoning where supported. Preserve the actual provider settings and token accounting. Low reasoning was used for Astra and thinking off for Gemma. These settings are not equivalent. Reject unsupported settings explicitly. No unbounded retries, automatic provider switching or automatic budget increases.

Example of the evidence allowed back to the DDL author after a verified comparison:

```json
{"stage":"behavior","table":"Route","operation":"insert",
 "input":{"RouteID":100,"IsActive":1},
 "source":{"kind":"rejected","category":"identity"},
 "target":{"kind":"accepted","stored":{"RouteID":100,"IsActive":1}}}
```

- Allow feedback for parser or policy violations, ordinary DDL errors, structural differences and reproducible semantic mismatches. Distinguish formatting, truncation and no-output failures. Count consumed model calls. Do not run partial SQL. Block authorization, billing, network, environment, cleanup and reference failures independently. Do not ask AI to solve them.
- Policy and safe execution are prerequisites for any database score. A safe script with a fidelity defect may be tested to gather feedback. It must build and pass required structural checks before it can win. Evaluate the same eligible cases on every viable attempt. Track newly fixed IDs, lost matches and newly rejected valid writes. Never replace a previous best with a regression, a smaller tested set, a new unverified result or a new lost valid write. Prefer a strict superset of matches, then fewer lost valid writes on unchanged coverage. Keep the earlier candidate on a tie or incomparable change. Show the tradeoff.
- Keep first, last and best distinct. An unscorable script is not a zero. Persist failed attempts for diagnosis, never as deployment artifacts. If there is no complete candidate, retain the most informative partial evidence with a blocked status. No manual edit to make a run pass.
- Verification requires nonempty behavioral coverage, required structural and positive controls passing, zero differences within the frozen required scope, no missing or unverified required cases, source stability, confirmed cleanup and a matching fresh replay. A declared insert-only suite can earn `verified_for_suite` when all these gates pass. Label updates and deletes untested and carry the verified scope in every outcome and report. A duplicate removed without coverage loss is harmless. Report missing features, invalid excluded scenarios and skipped coverage explicitly. Never imply equivalence beyond the tested domain.

## Isolation, safety and portability

**Never test writes against the live source or real target, even rolled back.** Reconstruct a source copy and test on separately provisioned disposable spaces. Give SMT no database creation rights by default. Accept only administrator-designated labs with identifiable markers, restricted roles and a provable separation from real resources. Check actual server, database, namespace, principal and permissions after connection. Do not rely only on different connection strings. Reject aliases to protected endpoints, mixed roles, overlapping leases and any ambiguity. Do not open a production target connection just to compare identities. Require a trusted lab identity and isolation policy.

Use unique per-run namespaces or exclusive leases of pre-created empty slots. A shared scratch database with separate schemas per target and run is a preferred option where supported. Use pinned sessions with verified namespace resolution. Require the DDL to use local, unqualified object names in this mode. Reject cross-namespace references, untrusted name resolution and ambiguous defaults. Keep session setup in trusted driver code. This lets the exact candidate bytes work in a second namespace without rewriting them.

Recreate objects or use a proven pristine clone for each reference capture, control, case and attempt. **Rollback does not reliably reset identities or sequences.** Never let a failed insert change the next test's starting point. Validate isolation by running cases alone, reordered and after a failed insert. Multi-write scenarios retain their intentional internal order. Record cleanup on success, cancellation, failure and timeout. If interrupted, quarantine the slot and record ownership for safe recovery. Clean only positively identified objects created by that lease. Never drop or truncate unrelated objects or use broad cascading cleanup.

### Model DDL boundary

1. Treat the full response as hostile until validated. Require a bounded, complete target script. Parse the entire dialect including statement boundaries. Reject ambiguous or unconsumed text before executing the first statement. Enforce a small positive grammar per engine and version. No regex or semicolon splitting as the security boundary. Store exact bytes and parsed statement spans. No regenerated or silently patched SQL.
2. Plain mode permits ordinary tables, keys, checks, supported defaults and identity options, supported indexes and narrowly scoped constraint additions. Allow only known objects in the frozen map and expressions with validated operands and functions. Reject missing or extra tables and columns, unrestricted queries, data writes, destructive DDL, privilege changes, session changes, dynamic SQL, file/network access, administrative operations, foreign objects, client directives and hidden statements. Inspect the live scratch catalog for actual types, widths, precision, defaults, key order, generator settings, indexes and relationships. Surface uncertain cross-dialect equivalence explicitly. Never require text equality with deterministic SQL.
3. Add functions and triggers only behind a reviewed per-engine capability. Start with invoker-only, bounded row normalization of declared columns with local expressions and no arbitrary reads or side effects. Validate the body as well as the outer statement. Reject elevated rights, external calls, dynamic execution and hidden recursion. Preserve the exact script and caller input. Never require a trigger for a plain schema or relax the policy on retry.
4. Separate construction and test privileges. Use dedicated restricted accounts or provable role changes, verified connection settings, short statement/lock deadlines, server resource bounds and cancellation. No privileged administrative client for model content. Disable multi-statement execution outside trusted parsing and batching. Never pass the model a database connection.
5. **Build gate.** SMT's `Makefile` builds Linux amd64, macOS arm64 and Windows amd64 with `CGO_ENABLED=0`. Bench currently uses `pg_query_go/v6` with cgo for PostgreSQL parsing. Do not import that dependency blindly. Prototype a bounded pure-Go parser for the allowed subset or an embedded parser compatible with these binaries. Differentially test accepted syntax and statement boundaries with each real engine and Bench where available. If a safe parser is unavailable, report unsupported validation and prohibit execution for that adapter. Do not install sidecars or weaken the gate.

### Data sent to models

Support injectable OpenAI and LM Studio clients first. Add Anthropic, Gemini or other providers through the same interfaces. Use named provider resolution without hardcoded model IDs. Keep the local path restricted to explicitly configured local endpoints. Treat nonlocal routes as disclosure, including redirects or provider aliases. Enforce explicit per-run or caller-supplied scoped consent before either role can send schema data remotely. Show destinations, model names and scope before sending. Do not silently retry in the cloud after a local failure.

Send only necessary schema facts and sanitized synthetic feedback. Treat identifiers, expressions and all database messages as untrusted data. Exclude production rows, comments, secrets, connection strings, host names, unrelated catalog data, logs and reasoning traces. Defaults and names can themselves be sensitive. Block unsafe disclosure or request local processing. Record any redaction that prevents reliable verification. Reuse suitable transport code, but preserve bounded replies, deadlines, request isolation, safe error categories and reasoning-token visibility. Bench's OpenAI transport uses Responses with storage disabled. SMT's existing generic chat path is not automatically interchangeable.

## Report, replay and future application

Use a separate, versioned bundle under `migration.data_dir/runs/<run-id>/ai/`. Write new files atomically with private permissions and reject path traversal, symlinks and overwrites. Keep secrets and personal data out of history, notifications, prompts and exports. Record a sanitized run through both checkpoint backends. Preserve legacy `ddl/manifest.json` and `RendererVersion` semantics. The new CLI and library must agree on the meaning of each outcome.

| Artifact | Required contents |
|---|---|
| `manifest.json` | Bundle version, SMT build, pair and capabilities, engine versions and settings, scope, name map, policy/compiler/comparator/prompt versions, selected index, completion and cleanup status, SHA-256 of each input and output. |
| `source.json`, `tests.json`, `reference.json` | Reproducible sanitized catalog, source reconstruction provenance, frozen logical actions, bindings, exclusions, controls, both captures and per-case stability. |
| `attempts/<n>/` | Exact candidate, validation and build outcome, statement spans, catalog read-back, case observations, gains and losses, safe feedback, role/model settings, duration and token usage. Store refused output as inert text. |
| `selected.sql`, `report.json`, `report.md` | Exact selected bytes if available, their digest, scoped verdict, test and coverage totals, attempt history, gaps, differences, human impact and replay evidence. Drafts use `draft.sql`. Keep partial candidates prominently unverified. |

Show a concise operator summary with scope, mode, matched/scored/proposed, rejected valid writes, wrong stored values, coverage gaps, exceptions and suggested investigation. Example finding for a human reviewer — “A fractional stop number was accepted by both engines. The source stored 2 and the target stored 3. Check whether clients can supply fractional stop numbers.” Keep machine-readable values available. The user should not need to inspect pages of DDL to locate the issue.

Use explicit typed outcomes such as `verified_for_suite`, `differences`, `incomplete`, `draft_only`, `blocked` and `cancelled`. For a requested full plan return success only for `verified_for_suite`. Return validation exit 4 for differences or inadequate evidence. A requested draft can exit 0 with `draft_only` and a conspicuous warning. Follow [existing exit codes](cli.md#exit-codes) for operational failures. Preserve model availability, billing and rate-limit failures distinctly. Never exit successfully on cleanup failure.

Report reads evidence locally. Replay verifies hashes, policy versions and bindings, uses new scratch spaces, repeats the source captures and selected target run, and writes a new linked run without editing the original or contacting a provider. Fail on changed inputs, ambiguous results or incompatible versions. Never trust an editable “passed” field. Hashes detect changes against a trusted digest. They do not authenticate a self-modified bundle.

**Later apply milestone only.** Require explicit approval bound to a trusted plan digest, the intended target identity and the source fingerprint. Recheck current policy, environment compatibility, source stability, empty scope and actual permissions. Refuse tampering, drift, unverified plans or existing objects. Apply the same validated statement bytes in order with no model call, regeneration or name-only skips. Reinspect the target catalog. Stop on first failure, preserve the partial state and report recovery instructions. Do not assume transactional DDL or retry automatically. This needs separate authorization and review. There is no production execution path in this handoff's first project.

## Worked example and first regression

This small synthetic source is enough to rebuild the first fixtures without access to any earlier session. SQL Server to PostgreSQL is one example of the general workflow.

```sql
CREATE SCHEMA [Carrier];
GO
CREATE TABLE [Carrier].[Route] (
    [RouteID] bigint IDENTITY(41,3) PRIMARY KEY,
    [IsActive] smallint NOT NULL DEFAULT 1
);
GO
CREATE TABLE [Carrier].[Stop] (
    [RouteID] bigint NOT NULL REFERENCES [Carrier].[Route] ([RouteID]),
    [StopNo] int NOT NULL,
    [Cost] decimal(8, 2) NULL,
    CONSTRAINT [PK_Stop] PRIMARY KEY ([RouteID], [StopNo])
);
```

Use this **scripted model response** for attempt one. The test author must never receive it. In real use the translator writes the script itself.

```sql
CREATE TABLE "route" (
    "routeid" bigint GENERATED BY DEFAULT AS IDENTITY (START WITH 41 INCREMENT BY 3),
    "isactive" smallint NOT NULL DEFAULT 1,
    CONSTRAINT "pk_route" PRIMARY KEY ("routeid")
);
CREATE TABLE "stop" (
    "routeid" bigint NOT NULL,
    "stopno" integer NOT NULL,
    "cost" numeric(8, 2) NULL,
    CONSTRAINT "pk_stop" PRIMARY KEY ("routeid", "stopno"),
    CONSTRAINT "fk_stop_routeid" FOREIGN KEY ("routeid") REFERENCES "route" ("routeid")
);
```

Use the JSON cases above. Add a three-insert sequence and an orphan child as frozen controls. The ordinary route IDs are 41, 44, 47 within one case. Both source captures reject explicit ID 100. Attempt one accepts it. The scripted second response returns the **whole** script with `GENERATED ALWAYS` in place of `GENERATED BY DEFAULT`. It rejects the same input and preserves earlier matches. Assert two DDL calls, one test call, unchanged case hashes, no edits by SMT, no extra provider call during replay and no target connection. Verify that a structurally flagged identity difference remains visible even when the safe candidate is exercised in scratch for feedback.

Run a separate negative fixture that also supplies `StopNo = 2.75` as a decimal literal to an integer column. Both engines accept it. SQL Server stored 2 and PostgreSQL stored 3. This remains a difference after the ID correction. An exhausted loop must retain the best evidence and report the unresolved discrepancy. Do not change the input or teach the evaluator the expected number.

### Evidence and its limits

- The initial deterministic script passed 25 checks yet produced IDs 1, 2, 3. Gemma's first script preserved the sequence but accepted a manual ID. A targeted feedback run corrected that and passed 26/26. These are distinct experiments.
- On the same two saved Gemma scripts, Astra independently proposed 40 tests per prompt and 38 were scored in each. Both plans caught the manual ID problem. Matches went from 35/38 to 36/38. Fractional inputs to two integer columns still changed stored values. Both identity-related unclassified errors stayed unscored. Gemma's general plan scored 9 of 10 proposed tests and missed the ID bug. Its systematic plan scored 12 of 15 and caught it. Generation quality is about detecting real discrepancies and coverage, not a higher fraction of matching writes.
- On separate trigger-enabled translations Astra reached 92/92 generated checks on Recordings and 161/161 on Fulfillment, then 39/41 and 39/40 on independent checks. Those generated suites were metadata-driven. They did not use the new AI test author. The original 66-case AI-only, unchanged-write run reached 62/66. A different experiment needed an input adapter for 66/66. Do not conflate those outcomes. Precision lost before a trigger sees the input can be irrecoverable.
- These measurements support trying the design. They establish neither general coverage nor production readiness. Keep independent synthetic holdouts and the frozen [behavior suite](behavioral-acceptance.md) out of the feedback loop. Label their actual reference engines and versions.

## Source map for the next session

At drafting, SMT was based on `7289a86e060a9d58415a7d54e8e3f0246c0c399b`. The sibling `../smt-bench` checkout was based on `b7b31fc1b688a42e884be3534685cda075bd9e1a` **plus local files**. Check `git status --short` in both. In Bench the discovery command and package were untracked, and the identity probes, observations, tests and docs had working-tree edits. A checkout of the hash alone omits that work. Read the local files in place. Do not reset, switch, commit or otherwise modify the sibling repos. If absent, the contracts, fixtures and checks here are sufficient to start.

| SMT location | Where to integrate |
|---|---|
| `cmd/smt/main.go`, `run.go`, `config_loader.go`, `init.go` | Command registration, resolve mode in `runCreate` before `validateCreateSupport` or target construction, honor profile precedence, signal handling and wizard defaults. |
| `internal/config/config.go`, `internal/secrets/secrets.go`, `internal/dbconfig` | Preserve omission, validate generation choices, resolve provider aliases and scratch options, test sanitization of nested credentials and exported profiles. |
| `internal/orchestrator/{orchestrator,phases,ddl_plan,manifest}.go` | Reuse source-only setup, scoping, history and fingerprint patterns. The existing `runAllPhases` re-renders. Do not route saved plans into it. Avoid legacy notification paths leaking SQL or feedback. |
| `internal/driver/{registry,dialect,identifiers,reader,types}.go`, engine `reader.go` files, `internal/pool/factory.go` | Resolve drivers, quote identifiers, read side objects and supplement native metadata. Keep existing driver contracts and registration intact. |
| `internal/driver/ai_typemapper.go`, `ai_verify.go`, `ai_schemafix.go` | Inspect provider and legacy review behavior. Keep translation and test design independent of old mapper prompts, caches and suggestions. |
| `internal/checkpoint`, `internal/exitcodes`, `schema/`, `schema/canonical/` | Both state backends, typed exits, stable public APIs and compatibility fixtures. No mixed legacy and AI fingerprints. |

| SMT Bench reference | Reuse and changes needed |
|---|---|
| `cmd/autoprobe/ai.go`, `catalog_model.go`, `trigger_feedback.go`, `observe.go` | Study `runModel`, `evaluateModel`, bounded feedback, controls and scoring. Replace pair-specific assumptions with the shared workflow. |
| `cmd/discoverprobes/{main.go,systematic.txt,README.md}` | Independent generation, separation of proposal and replay, hashes and prompt structure. Its proposal CLI used local inference. Astra proposals were supplied externally as saved plans. Integrating provider-independent discovery with translation is new work. |
| `internal/probediscovery/{compile,run,isolate}.go` and adjacent tests | `Compile`, `Screen`, `RunChecked`, setup controls, row snapshots and retry evidence. Numeric-only prototype with 16 tables, 32 columns per table and public-schema assumptions. Remove hardcoded dialects, shared counters and container client paths. |
| `internal/autoprobe/`, `internal/sqlsource/`, `internal/postgres/` | Inspect source guards, parent rows, metadata probes, catalog and trigger allowlists, negative policy tests. Preserve the ideas. Docker transport stays in Bench. |
| `internal/openai/{client,catalog}.go`, `internal/lmstudio/client.go` | Provider budgets, finish states, prompts and corrections. Generalize dialects and model roles. Avoid forced triggers or a hardcoded model. |
| `cmd/autoprobe/testdata/{parcels,recordings,fulfillment}.sql` | Later mixed-type, quoted identifier, temporal, composite key, multi-table and cascade tests. Mark unsupported scope explicitly until each adapter is ready. |

## Delivery sequence and acceptance gates

When the owner asks to follow this branch, start from the reviewed handoff on `main`, check for unrelated changes, and create a fresh implementation branch such as `codex/ai-migration-workflow`. Do not require the owner to repeat the design. Work through these milestones in order, with scoped commits. Use recorded model replies and fake sessions by default. Report evidence and any unrun gates truthfully. This plan grants no permission to spend credits, send real schema data, provision databases, deploy, push or merge.

1. **Scripted end-to-end test.** Introduce the facade, pure state machine, typed observations, in-memory artifact sink and test doubles. Exercise the two-call design, correction and replay from the example. Reverse the source and target using scripted outcomes to prove the reference follows the source. Include a deliberately regressing third candidate, a repeated candidate and a provider failure. Assert no hidden renderer fallback, no model-authored verdicts and no call on replay. This is the first reviewable unit.
2. **Selection and safety contract.** Resolve the scoped repository policy change before live execution. Add the mode table, provider roles, config/profile round trips, redaction, capabilities, scratch checks and CLI routing behind fakes. Prove old profiles, old API calls, review-only settings and deterministic generation retain their behavior. Test missing credentials, ambiguous aliases, disabled network, cloud consent denied for either role and all conflicting flags before side effects.
3. **Catalog and test compiler.** Add normalized catalogs, native completeness checks, stable fingerprints, exact values and paired action compilation. Exercise numeric tables first. Fuzz malformed plans, conflicting names, comments, unknown keys, duplicate operations, ambiguous references, unexpected extra statements, overflows, empty suites and limits. Test both driver-bound and literal semantics. Write an adapter conformance suite reusable for every engine.
4. **Isolated database proof.** Establish release-compatible parsing and role separation before any generated SQL runs. Use synthetic fixtures and recorded target scripts. Begin with Routes and Stops, then run a reverse direction and a MySQL pair early to expose assumptions. Prove scratch misconfiguration is refused, counters reset, rejected writes do not contaminate later tests, cleanup survives cancellation and the source copy matches. Include denied access to unrelated objects. No live model needed.
5. **Close the loop.** Connect both AI roles, bounded feedback, no-regression selection, evidence persistence and replay to the CLI and Go API. Mock HTTP for successful, truncated, malformed, rate-limited, exhausted-credit and timed-out responses. Verify no sensitive fields in requests, exports or logs. Run local and hosted smoke tests only when authorized. Replaying with model credentials removed must reproduce stored outcomes.
6. **Qualify the supported engines.** Generate the ordered matrix as in `internal/orchestrator/crm_acceptance_test.go`. Use the same suite and scoring rules for all cells. Test real native source definitions and fresh scratch destinations with positive controls, defaults, generated keys, unique/null handling, composite keys, referential actions, updates, deletes and numeric boundaries. Require same-engine controls, reverse directions and known bad candidates. Do not mark a pair supported solely because the deterministic CRM matrix passed.
7. **Broaden coverage.** Add typed text, byte, date and time actions, mixed-type schemas, multi-table dependencies and platform-specific function/trigger policies behind capability gates. Keep holdouts hidden, preserve unresolved differences and verify application writes remain unchanged. Publish a versioned pair/feature matrix with unsupported combinations visible. Add external Go consumer tests for caller-owned configuration and a model-free deterministic consumer.
8. **Product readiness.** Update `README.md`, `config.yaml.example`, `docs/cli.md`, library examples, privacy, setup, cleanup, recovery and compatibility docs. Validate release builds, failure exits and reproducible offline reports. Leave DMT integration, Bench adoption of the new facade and saved-plan application for separately scoped projects.

### Proposed qualification matrix

Each cell below is a **required future test**, with independent capability and outcome records.

| Source ↓ / target → | SQL Server | PostgreSQL | MySQL |
|---|---|---|---|
| SQL Server | Same-engine control | First worked example | Cross-engine |
| PostgreSQL | Reverse example | Same-engine control | Cross-engine |
| MySQL | Cross-engine | Cross-engine | Same-engine control |

For every supported cell, run a valid candidate, an unsafe candidate that cannot execute, a legal script with a behavioral defect, a correction, a regression and model-free replay. A valid test of the **evaluator** can deliberately end with reported differences. No hardcoded perfect model score is a release gate. An unsupported feature must fail transparently before unsafe work. Track missing adapter features separately from translation mistakes.

### Verification for the implementation project

Run from SMT with the Go version in `go.mod`. Start with focused tests in the packages under change. These broader checks belong to the implementation project.

```sh
go test -short ./...
go test -count=1 ./...
go test -race -count=1 ./...
go vet ./...
make lint
make release-artifacts
```

Keep default tests hermetic. Check [live acceptance](live-acceptance.md) before any external suite. Existing CRM setup and teardown can replace databases. Use dedicated authorized labs only. Add separately gated matrix tests for this feature. Verify help text and example configuration, absence of credential lookups on offline paths, zero writes to real databases, unchanged deterministic goldens and public API compatibility. Check fresh builds outside the sibling Go workspace.

**Done for the first project** means a configured user can run `smt create` once, receive the best independently tested proposal or a precise explanation of what failed, inspect exceptions and replay the evidence without an AI key. An unconfigured user keeps the existing deterministic experience. A Go caller can do the same without an SMT installation, ambient secrets or an external command. Every claimed engine pair has live evidence for its stated scope. No production database is modified.
