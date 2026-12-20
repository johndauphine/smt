# Changelog

All notable changes to SMT are documented here. The format is based on
[Keep a Changelog](https://keepachangelog.com/en/1.1.0/), and this project
adheres to [Semantic Versioning](https://semver.org/spec/v2.0.0.html).

## [Unreleased]

### Added

- Hybrid scratch verification supports additional native and projected
  column types, identities, defaults, computed expressions and text checks.
  SMT independently tests supported email constraints with malformed values.
- Set `ai_migration.required_operations` to `[insert, update, delete]` for
  direct write coverage. The [full CRM hybrid suite](docs/experimental-ai-feature-matrix.md#full-crm-hybrid-admission)
  passed all nine directions on all 15 tables. The loopback lab accepts
  `sweep --full-crm --all-writes` to reproduce this scope. Insert-only
  remains the default.
- The loopback lab supports `sweep --full-crm --admission-only` to check
  all nine full CRM directions with model routes closed. Its summary now
  includes the table count and calls by role when a report is available.
- The [experimental stop-code reference](docs/experimental-ai-stop-codes.md)
  describes failures and operator actions.
- **Experimental `Verify` entry point** in
  `github.com/johndauphine/smt/experimental/migration`. It runs the
  behavioural harness on a complete candidate written by a trusted author,
  such as SMT's deterministic renderer, with no translator role. The
  candidate still passes the whole-script validation, is rehearsed once
  without correction, and can be replayed like any verified result. The
  report, its Markdown evidence and the CLI summary say who wrote the
  candidate and that no translator was called. This is step one
  of phase 1 of the [hybrid AI migration plan](docs/hybrid-ai-migration-plan.md).
- **Experimental `smt create --generation deterministic --verify`.** It
  rehearses SMT's own deterministic DDL in attested scratch labs against
  the configured test author's frozen suite. SMT renders the candidate
  itself from the checked catalog, with no translator and no correction
  loop. Scratch runs the renderer's exact bytes, and replay renders them
  again and requires identical bytes. Evidence bundles move to version 4
  and record the renderer version. The author label `deterministic` is now
  reserved, so an older bundle that used it as a free label no longer
  replays. Nothing is applied. See
  [verify the deterministic renderer](docs/experimental-ai-migration.md#verify-the-deterministic-renderer).
- **Strict expression mode in the DDL renderer**
  (`Renderer.WithStrictExpressions`). Every DEFAULT and CHECK must render
  through the expression IR, and accepted output is byte-identical to the
  default renderer. `Renderer.PrimaryKeyName` returns the primary key name
  the table statement emits.
- **Gap mode in the DDL renderer** (`Renderer.WithGaps`, package
  `internal/ddl/gaps`) for PostgreSQL, SQL Server and MySQL targets.
  Instead of refusing a site that only a legacy rewrite could translate,
  the renderer records a gap and renders a placeholder or a supplied fill
  inside SMT's own fixed wrapper. Gaps cover a DEFAULT or CHECK outside the
  expression IR, computed columns, filtered indexes and plain columns of
  an unknown type. Output with no gaps is byte-identical to strict mode,
  as described in phase 2 of the
  [hybrid AI migration plan](docs/hybrid-ai-migration-plan.md).
- **Fragment grammar** (package `internal/ddl/fragment`) for PostgreSQL,
  SQL Server and MySQL targets. `fragment.Check` accepts a model-authored
  fragment only if the whole text is one allowed value, predicate or type
  for its gap. It must use only the gap table's own columns and the
  target's allowlisted functions and types. Refusals carry a fixed code
  and never the fragment's text. The grammar is fuzzed and, where test
  databases are configured, checked against real engines. This is the
  first milestone of phase 3 of the plan. A default gap may name no
  column, since PostgreSQL and SQL Server refuse a column reference in
  a column default.
- **Hybrid programs** in `experimental/migration`, the second milestone
  of phase 3. SMT can leave numeric-column defaults and checks that are
  outside the expression IR to model-authored fragments. Every other
  byte comes from the deterministic renderer. Every fill must pass the
  fragment grammar, and composition is proved by rendering again with
  the fills. Provenance marks each model-authored byte. Native scratch
  renders a hybrid program again and re-checks its fills before running
  it, and the reference source copy places the source expressions
  verbatim.
- **Experimental `PlanHybrid`** in `experimental/migration`, completing
  phase 3. SMT renders the program, and the translator writes only the
  fragments at its gaps. It replies with strict JSON, one fragment per
  requested gap. A correction names only the gaps to replace, with a
  refusal code, the rejected statement or the failing step, and every
  other fragment carries forward. The gap gates below decide each gap's
  status. Replay needs no model: it renders the selected attempt again
  from its saved fills.
- **Experimental `smt create --generation hybrid`** (phase 5). The CLI
  runs `PlanHybrid` under the AI rules: `ai_migration` roles, lab trust,
  consent and no apply. It refuses `--draft-only` and `--source-ddl`.
  The report lists each gap's status and reason
  and the translator calls.
- **Anthropic Messages transport for AI migration** (phase 5). A named
  provider entry with `provider: anthropic` can serve either migration
  role. It keeps the remote-route rules: consent per invocation, a pinned
  origin and endpoint, no redirects and a strict JSON reply schema. A
  role's `reasoning` sets the effort; `off` is refused.
- **Gap gates for hybrid runs** (phase 4). Each gap is `verified` only
  when the frozen suite exercised it on the source, could tell it from
  its absence, and matched the source on every case that drove it.
  Otherwise it is `unverified` with `gap_not_exercised`,
  `gap_tests_insensitive`, `gap_behaviour_differs`, `gap_not_rehearsed`,
  or `gap_not_judged` for a run that stopped first. Any unverified gap
  caps the outcome at `incomplete`. A gap the suite does not cover may
  earn the run's one source-based repair, which names only gap IDs
  (`gap_coverage_unconfirmed`), and a behaviour correction never names
  it. That repair never stops the run: a replacement that cannot be
  proposed or frozen, whose connected scenario fails on the source, or
  that covers no more gaps, is discarded and the earlier suite is kept.
  Scratch, cleanup and catalog failures still stop the run.
  Replay recomputes every status from the saved evidence. Hybrid bundles
  saved before the gates existed no longer replay.

- **Loopback scratch-lab kit** (`labs/loopback`, development only).
  It runs six local servers with pinned TLS, the scratch slots and
  MySQL identity views SMT requires, CRM plus Pagila, Sakila and
  Northwind fixtures, and a `sweep` command that records SMT's own
  report fields per run. The first sweep's hybrid admission baseline
  is in the feature matrix.

- **Hybrid model description fixes** (phase 5). A catalog with a
  collation-neutral column was refused as unsafe for model disclosure,
  because the column's declaration was derived after its collation was
  replaced by the `neutral` marker. CHECK constraints over neutral text or
  booleans were refused the same way. They are now described through the
  expression IR when they parse closed. Debug logs name the refusing
  object for the model description, the hybrid skeleton render and the
  typed-pair check.
- **IR checks in the source scratch copy** (phase 5). The source scratch
  copy and its read-back now rebuild the CHECK predicates the model
  description admits through the expression IR, which live CRM runs
  stopped on. The fallback is bounded: text, boolean and exact numeric
  columns with literals of their own class, like-kind date/time columns
  compared only with each other, numeric `+ - *`, UPPER/LOWER of text,
  comparisons (ordering only on numbers and dates), IN, AND/OR/NOT and
  IS NULL; on PostgreSQL only lossless text or numeric casts. Read-back compares a canonical form, so an IN
  list stored as `= ANY (ARRAY[...])` or as an OR chain compares equal.
  Debug logs (`--verbosity debug`) now record why a scratch database
  could not open and the provider's error text; both can name lab
  connection identities.
- **Unique constraints compare equal to unique indexes** (phase 5, owner
  decision). The deterministic renderer has no unique-constraint
  statement and writes each one as a unique index of the same name, which
  the AI migration scratch comparison had reported as a schema difference
  on every SQL Server CRM run. The comparison now pairs them on table and
  columns; a plain index, or other columns, still differs.
- **Identity mode not compared between SQL Server and PostgreSQL**
  (phase 5, owner decision). The renderer writes PostgreSQL `GENERATED BY
  DEFAULT AS IDENTITY` for a SQL Server `IDENTITY`, as pass criterion 5
  allows, and the scratch comparison had required `ALWAYS`. Seed and
  increment are still compared; explicit-id inserts, where the modes
  differ, are left to behaviour cases.
- **Reduced lab fixtures** (phase 5). `labs/loopback/smtlab.py reduce`
  builds copies of the lab fixtures with exactly what SMT refuses
  removed, logging each change, for the live model runs.
- **Offset timestamps in the AI migration typed scope** (phase 5).
  PostgreSQL `timestamptz(p)` and SQL Server `datetimeoffset(p)` (p up
  to 6) are one `offset_timestamp` value kind, compared as an instant in
  UTC. MySQL targets are refused for such columns. Defaults on offset
  columns remain catalog gaps.
- **Booleans in the AI migration typed scope** (phase 5). PostgreSQL
  `boolean`, SQL Server `bit` and MySQL's signed `tinyint(1)` are one
  `boolean` value kind, bound and compared as `true` or `false`, with
  boolean literal defaults. MySQL `tinyint(1)` columns, previously
  exercised as integers, now take boolean test values.
- **Typed defaults in the AI migration typed scope** (phase 5). Literal
  and clock defaults on typed columns are rendered by SMT through the
  expression IR in hybrid and deterministic runs. Literal values are
  compared exactly; clock columns are compared for presence only. The
  MySQL catalog query now quotes literal defaults on non-numeric columns.
- **Collation-neutral text in the AI migration typed scope** (phase 5).
  Character columns under allowlisted collations (deterministic
  PostgreSQL collations, the SQL Server Latin1 General families, and the
  MySQL root, Unicode, general and binary collations) are admitted as
  neutral text, with test values confined to lowercase ASCII letters and
  digits so those collations compare them alike. Predicates over neutral
  columns are limited to equality and `IN` lists, and cross-engine keys
  to 400 bounded neutral characters. This roughly halves the type and
  collation catalog gaps on the lab schemas.

### Changed

- **Experimental generation default.** With `ai_migration` roles, `auto`
  and omitted modes now select hybrid, including in saved profiles.
  Use `--generation ai` or set `schema_generation.mode` to `ai` to keep
  whole scripts, drafts or SQL file input. Without roles SMT still uses
  deterministic generation. Hybrid stops on unsupported catalogs.
- Deprecated `smt create --apply-suggested` for removal in the next major
  version. It warns on preview and fails with `--apply` before connecting.
- **Connected test proposals may add rejection cases.** Up to eight
  independent cases whose IDs start with the reserved `reject_` prefix can
  follow the one case per table, with their own limit, so negative
  coverage keeps up with large schemas. A proposal reply may now hold 48
  cases. An independent-case proposal is still held to 40.
- **Hybrid test authors see the gap list.** `ModelRequest.TestGaps` names
  each gap by source name, and the author is asked to cover it. A static
  review can spend a `MaxTestRepairs` repair on an uncovered gap, naming
  only its ID in `TestFeedback.Gaps`. The HTTP model sends the list only
  on a test author request.
- Evidence bundles move to version 5, which adds the hybrid fields and
  records a rejected program statement's position in `Build.Statement`.
  Version 3 and 4 bundles, including deterministic candidates, still
  replay.
- The renderer's `unsupported source type` error keeps its text but now
  unwraps to `canonical.ErrUnknownType`, so callers can classify it with
  `errors.Is`.
- In strict expression mode, a MySQL `ON UPDATE` expression outside the
  expression IR is reported as `ON UPDATE of <column>`, not as the
  column's default.

### Fixed

- SQL Server `tinyint` renders as `TINYINT UNSIGNED` on MySQL, preserving
  values through 255. Drift comparison expects the same type. Renderer
  version 23 requires fresh evidence for renderer-bound replays.
- Hybrid MySQL scratch builds create tables in dependency order with
  inline foreign keys and checks, without requiring `ALTER`. The ordinary
  deterministic renderer still emits separate constraint statements.
- SQL Server sync plans check for multiple cascade paths and cycles
  across managed keys before adding foreign keys, in live and snapshot modes.
- Experimental model failures distinguish billing, model access and
  context limits from policy errors. Debug logs omit provider error bodies.
- SQL Server targets: `smt create` and the experimental migration program
  now refuse a schema whose foreign keys SQL Server rejects (a cascading
  cycle, a cascading self-reference, or two ON DELETE or two ON UPDATE
  cascade paths between the same tables), naming the keys, before any DDL
  runs. Previously the apply failed midway with error 1750 (for example
  Sakila, where `film` references `language` twice with ON UPDATE CASCADE).
- **SQL Server foreign keys with `RESTRICT`.** The deterministic renderer
  passed `ON DELETE RESTRICT` / `ON UPDATE RESTRICT` through to SQL Server,
  which has no such keyword and rejects the statement. It now writes
  `NO ACTION`, which SQL Server enforces the same way. MySQL and PostgreSQL
  targets keep `RESTRICT`. Found by live hybrid runs on Sakila.
- **SQL Server key storage, SQL Server to SQL Server.** The SQL Server reader
  now records a `NONCLUSTERED` primary key (`Table.PrimaryKeyNonClustered`),
  and the renderer keeps `PRIMARY KEY NONCLUSTERED` and `CREATE CLUSTERED
  INDEX` when both source and target are SQL Server. Other sources are
  unchanged. Found by live hybrid runs on Northwind. This change first
  appeared in renderer version 22.
- **Experimental scratch comparison of widened columns.** Across engines, a
  source column now matches a target column that holds every one of its
  values: wider integers (MySQL `INT UNSIGNED` as `bigint`, `BIGINT
  UNSIGNED` as `numeric(20,0)`, signed `TINYINT` as `smallint`) and longer
  or unbounded text (`TINYTEXT` as `text`), the widenings the renderer
  makes on purpose. A narrower column, and every same-engine run, still
  differ.
- **Signed `TINYINT` on SQL Server.** A signed MySQL or PostgreSQL-sourced
  `tinyint` rendered as SQL Server `TINYINT` (0..255), losing negative
  values. It now renders as `SMALLINT`. SQL Server and unknown sources keep
  `TINYINT`.
- **Experimental MySQL scratch builder role includes `INDEX`.** The
  attested builder role is now `SELECT, CREATE, DROP, REFERENCES, INDEX,
  LOCK TABLES`; without `INDEX` a deterministic program's separate
  `CREATE INDEX` failed with error 1142. The role is still exact, so
  existing MySQL scratch slots need the grant added. Whole-script
  candidates remain limited to inline indexes.
- **Experimental local model timeout.** A migration model on the local
  machine may now wait up to 30 minutes per request (cloud endpoints stay
  at three), so slower local models can finish a large test suite. The
  loopback lab's `trust --local-timeout` sets it (default 1800 seconds) and
  can write an `openai-migration` provider entry (`--openai-model`).

- The AI migration SQL Server metadata read-only check accepts SQL Server
  2022's `VIEW SECURITY DEFINITION` and `VIEW PERFORMANCE DEFINITION`
  (and their server-level `VIEW ANY` forms), which `VIEW DEFINITION` and
  `VIEW ANY DEFINITION` imply, and `VIEW DATABASE PERFORMANCE STATE` and
  `VIEW DATABASE SECURITY STATE`, which `VIEW DATABASE STATE` implies.
  SQL Server 2022 readers granted database-level `VIEW DEFINITION` or
  `VIEW DATABASE STATE`, or server-level `VIEW ANY DEFINITION`, previously
  stopped with `catalog_unavailable`.

- **Connected test scenarios no longer fail on link tables**
  ([#260](https://github.com/johndauphine/smt/issues/260)). A positive
  update in a new proposal may change only the columns SMT lists for its
  table. That excludes foreign key columns, and columns another table
  references, unless it cascades into a plain child column. A table with
  no such column makes a new run use independent cases. Frozen cases from
  earlier runs replay as before.
- **One source failure no longer ends a connected run unrepaired**
  ([#261](https://github.com/johndauphine/smt/issues/261)). The test
  author gets one replacement proposal. Its feedback names only the failing
  step's table, operation and position, never the source's observation.
  The report keeps the replaced suite's digest and source issue in
  `DiscardedSuites`.

## [1.6.0] - 2026-12-18

SMT 1.6 can translate and test a set of related tables from a SQL file or
live source metadata. Once you configure the models and isolated databases,
the experimental workflow runs unattended. Deterministic DDL generation
remains the default.

### Added

- **Source SQL files** ([#258](https://github.com/johndauphine/smt/pull/258)).
  Use `smt create --source-ddl FILE` with the
  [file configuration](https://github.com/johndauphine/smt/blob/v1.6.0/docs/experimental-ai-migration.md#use-a-source-sql-file).
  SMT validates the entire file before connecting, records its SHA-256
  digest and reads the schema back from an isolated source database.
- **Tests across related tables.** For supported schemas of 7 to 40 tables,
  SMT can insert parents before children, use the inserted keys for updates
  and delete children first. Reports count matched actions and rejected
  writes. A rejected write must have the same reason and resulting data on
  both databases.

### Changed

- **Automatic corrections.** SMT can ask the test author to replace an
  update that repeats the inserted values before it freezes the suite.
  It evaluates translations against observed source behavior and stops
  if it cannot confirm execution or cleanup.
- **Unattended CRM benchmark** ([#257](https://github.com/johndauphine/smt/pull/257)).
  The separate 15-table benchmark uses the same retry and selection logic
  as the CLI. It records every attempt and distinguishes first-pass results,
  automatic recoveries and failures across all nine database directions.
- SMT derives MySQL primary key names, supports inline secondary indexes
  in MySQL rehearsal and aligns SQL Server session settings between live
  catalog inspection and scratch databases.

### Upgrade notes

- Existing deterministic configurations and renderer version 21 are
  unchanged. AI rehearsal requires isolated scratch databases. AI generation
  refuses `--apply`. Remote model calls require `--allow-cloud`.
- Verification covers the frozen suite and declared operations. The default
  scope is insert only. Set `ai_migration.required_operations` to
  `[insert, update, delete]` for all three operations. See the
  [tested schemas and limits](https://github.com/johndauphine/smt/blob/v1.6.0/docs/experimental-ai-feature-matrix.md#ordinary-cli-survey-schema).

## [1.5.0] - 2026-12-17

SMT 1.5 adds source fidelity checks and an experimental way to test
AI-generated schemas against source database behavior. Existing configurations
keep deterministic SQL generation and the legacy fidelity profile by default.

### Added

- **SQL Server to PostgreSQL fidelity checks** ([#254](https://github.com/johndauphine/smt/pull/254)).
  Use `--fidelity checked` with `create`, `drift` or `sync` to assess
  supported source restrictions. SMT can preserve the SQL Server `tinyint`
  range, bounded `varbinary` lengths and literal binary defaults. Use
  `--fidelity strict` to block plans with unresolved findings. Existing
  tables have a narrower comparison scope. See the
  [CLI contract](https://github.com/johndauphine/smt/blob/v1.5.0/docs/cli.md#opt-in-fidelity-profiles).
- **Opt-in Go API.** [`schema.NewFidelityRenderer`](https://github.com/johndauphine/smt/blob/v1.5.0/docs/public-fidelity-api.md)
  returns deterministic SQL alongside structured fidelity findings. Existing
  `schema.NewRenderer` callers and custom dialects remain compatible.
- **Experimental AI migration** ([#255](https://github.com/johndauphine/smt/pull/255)).
  Configure `ai_migration` to have an independent test author propose
  synthetic writes before translation. SMT freezes the tests and compares
  actual source and target behavior, including affected rows, rejection
  reasons and resulting data. The verdict covers only the declared scope.
  Unchecked operations are listed in the report.
- **Drafts, reports and replay.** Use `smt create --draft-only` for static
  checks, `smt ai report` to inspect saved evidence offline, and
  `smt ai replay` to repeat a run in fresh scratch databases without model
  calls. The [operator guide](https://github.com/johndauphine/smt/blob/v1.5.0/docs/experimental-ai-migration.md)
  covers LM Studio, OpenAI, evidence authentication and lab setup.

### Upgrade notes

- The deterministic renderer version advances from 20 to 21. Regenerate
  and review saved plans before applying them. Existing snapshots remain
  readable. Opt-in fidelity manifests carry additional optional fields.
- Experimental AI generation refuses `--apply`. Execution is restricted to
  administrator-designated scratch databases, and cloud requests require
  explicit `--allow-cloud` consent. Keep deterministic generation for
  deployment. The [feature matrix](https://github.com/johndauphine/smt/blob/v1.5.0/docs/experimental-ai-feature-matrix.md)
  distinguishes supported operations from fixture-specific test coverage.

## [1.4.0] - 2026-07-26

### Added

- **Public schema-evolution DDL API** ([#247]) — `schema.Renderer` now
  exposes deterministic drops for schemas, tables, indexes, and named
  constraints; column add/drop/type/nullability/default changes; and table
  truncation. The public API returns ordered `schema.Batch` artifacts and
  keeps execution, retry, and transaction policy with the caller. Built-in
  capability reporting covers PostgreSQL, SQL Server, MySQL, SQLite, and
  ClickHouse; unsupported operations return
  `*schema.UnsupportedFeatureError` instead of silently degrading or proposing
  a rebuild. PostgreSQL supports the complete current surface and explicit
  cascade; SQL Server and MySQL support the non-cascade surface; SQLite and
  ClickHouse advertise only their supported subsets. MySQL/SQLite destructive
  batches carry same-connection cleanup semantics, SQL Server default
  replacement is an ordered same-connection batch, and SQLite sequence cleanup
  is explicitly best effort. `EvolutionCapabilities` is a companion extensible
  public capability surface, preserving existing exported `Capabilities` and
  `Statement` struct layouts. `RendererVersion` 19 → 20.

- **Expression IR for DEFAULT / CHECK translation** ([#175]) — new
  `internal/expr` package: a source default or CHECK predicate is parsed once
  into a small dialect-neutral tree (`ParseDefault` / `ParseCheck`), rendered
  to any of the three targets from that one parse (`Render`), and compared
  structurally (`Equal`). All three targets — not just PostgreSQL — now share
  one translation with equal coverage (now/UTC-now/uuid families,
  `CONVERT(date, …)`/`::date` casts, `ISNULL ≡ COALESCE ≡ IFNULL`,
  `CONCAT ≡ ||`, boolean 0/1 rewrites, `IN` lists, LIKE-bracket-class and
  regex forms, MySQL fsp-matched now-defaults) and one **fail-closed
  invariant**: an unparseable or unknown-function expression is rejected on
  every target (`expr.RejectUnknownFunctions`, lifted from the pg-only gate)
  instead of silently passed through — previously a cross-dialect
  `DATEADD(...)` default reached MySQL targets verbatim. The string-literal
  corruption hole is closed: function-name text inside a string literal
  round-trips unchanged (the old pipeline's blind `ReplaceAll` corrupted it).
  The default classifier (`defaultExpressionClass`) and
  `DefaultExpressionsEquivalent` now delegate to `expr.Equal`/`ClassLabel`
  with the historical class vocabulary preserved. `RendererVersion` 4 → 5:
  output normalizes spacing/quoting, MSSQL/MySQL boolean CHECK comparisons
  render as `[IsActive] = 1`, UTC now-defaults on MySQL render as
  `(UTC_TIMESTAMP(n))` instead of losing UTC-ness to `CURRENT_TIMESTAMP(n)`,
  pg's `= ANY (ARRAY[...])` checks normalize to portable `IN (...)`, and
  lexical `::casts` are stripped. Forms outside the IR grammar (CASE,
  subqueries, vendor functions) keep their legacy per-target pipeline,
  now uniformly gated.
- **Snapshot-mode sync** ([#167]) — `smt sync --against snapshot` diffs the
  current source schema against the latest stored snapshot (the offline
  question the pre-#143 sync answered, now an explicit mode with scope
  filtering, create_* object-kind gating, plan summary, and
  unsupported-change refusal) and renders deterministic ALTERs with the same
  risk gating as the default live-target mode. Planning opens no target
  connection; `--apply` does. `--against target` remains the default and is
  unchanged. Fixed in passing: `Diff.Normalize` / `Diff.WithTargetSchema`
  mutated table data shared with the caller's snapshot through slice backing
  arrays — both now deep-copy, so `--apply --save-snapshot` persists a clean
  baseline.

### Changed

- **Side-object AI review uses structured comparison** ([#177]) — index,
  foreign-key, and check-constraint finalization review no longer asks a model
  to judge free text. SMT now parses its generated side-object DDL and compares
  it deterministically against the source metadata: index uniqueness and
  ordered column/include/filter shape, FK local/reference pairs and
  referential actions, and CHECK predicates through the expression IR when
  feasible. Side-object findings in logs and `manifest.json` now use the
  `deterministic_comparator` method label; readers should still tolerate older
  v1 manifests that contain `free_text_auditor`.
- Documented the published v1.0.0 release status, artifact list, CI status,
  release-blocker closure, and validation artifacts.
- Added a CI CRM fixture matrix that runs every supported source-to-target
  permutation across SQL Server, PostgreSQL, and MySQL.

## [1.0.0] - 2026-06-22

### Added

- **Hermetic CI and default test isolation for v1 release gates** ([#145],
  [#146]). GitHub Actions now runs unit tests, race tests, lint, and a CLI build
  without host secrets; default unit tests ignore host AI secrets unless
  `SMT_LIVE_AI=1` explicitly opts into live provider access.
- **Repeatable live database acceptance matrix** ([#147]). The v1 release gates
  include the existing StackOverflow2010 SQL Server to PostgreSQL path plus a
  CRM matrix covering SQL Server, PostgreSQL, and MySQL each as a source and as
  a target, with stable archiveable reports under `.acceptance-artifacts/`.
- **Explicit live AI smoke gate** ([#152]). `make test-live-ai` exercises the
  configured provider only when `SMT_LIVE_AI=1`, covering `CallAI`, AI DDL
  parsing, advisory diagnosis, and expression-fix validation without recording
  raw provider responses or secrets.
- **v1.0.0 release packaging and install docs** ([#151]). The release checklist
  documents supported artifacts, checksum generation, first-run setup,
  install/update flow, no-AI defaults, optional AI configuration, and exact
  release-gate commands.

### Fixed

- **Per-migration schema-object booleans reliably override global defaults**
  ([#150]). Explicit `false` for `migration.create_indexes`,
  `create_foreign_keys`, or `create_check_constraints` now remains false even
  when the global secrets default is true; tests cover global nil/true/false
  against omitted/true/false migration values.
- **v1 persisted artifact compatibility policy documented** ([#154]). The
  policy now covers state DB migration behavior, snapshot read compatibility,
  run-manifest reader fields, `RendererVersion` semantics, and the accepted
  0.x snapshot migration path. A pinned v1 snapshot fixture deserializes in the
  test suite.
- **AI-review finding source is explicit** ([#157]). Table DDL findings are
  labeled as deterministic-comparator results; index, foreign-key, and
  check-constraint findings are labeled as free-text-auditor results in logs and
  `manifest.json`. Structured side-object comparison later replaces that 1.0
  side-object method in [#177].
- **v1 CLI surface documented** ([#155]). `docs/cli.md` enumerates commands,
  flags, stability labels, and exit codes; the only v1 experimental flag is
  marked in help text.
- **v1 sync support contract documented and pinned** ([#148]). The docs list
  supported sync changes, unsupported/refused classes, data-loss gating, and
  apply-stop behavior; tests cover unsupported metadata classes and CLI
  unsupported-change output.
- **Apply failure and recovery behavior documented** ([#149]). The v1 contract
  now states that `create --apply` and `sync --apply` stop at the first failed
  statement, keep artifact SQL as the recovery record, avoid cross-dialect
  whole-plan transactions, and document rerun/idempotency expectations.

### Removed

- **Deprecated 0.x AI-review config aliases removed** ([#153]). `migration.ai_verify`
  and `migration.ai_verifier_model` no longer load in v1 configs. Rename them to
  `ai_review.enabled` and `ai_review.model` respectively.

## [0.12.1] - 2026-06-21

### Fixed

- **TZ-aware timestamps no longer flatten to naive `DATETIME` on MySQL targets**
  ([#169]). A PostgreSQL `timestamptz` or SQL Server `datetimeoffset` source now
  renders to MySQL `TIMESTAMP` (which stores UTC and converts on read) instead of
  timezone-naive `DATETIME`. The canonical Timestamp mapper gated on
  `UTCNormalized` rather than `WithTZ`, so the same canonical `tzaware_dt` stayed
  TZ-aware on PostgreSQL/SQL Server targets but lost it on MySQL — a fidelity
  regression the deterministic `tz_class` comparator flagged. The comparator is
  reconciled to accept MySQL `TIMESTAMP` for a TZ-aware source (MySQL `DATETIME`
  still flags a genuine loss). `RendererVersion` 3 → 4.
- **AI-review false positives from an incomplete parser contract** ([#168],
  [#170]). The AI-review comparator read four `Column` attributes the parser
  prompt never asked the model to emit, so every affected column false-positived
  regardless of reviewer model (local and cloud alike): fractional-seconds
  precision (`timestamp(6)` vs `timestamp`, also `TIME(N)` / `DATETIME2(N)` /
  `DATETIMEOFFSET(N)`) ([#168]); MySQL `UNSIGNED` (`INT UNSIGNED` vs `INT`); the
  `tinyint(1)` boolean display width (`TINYINT(1)` vs `TINYINT`); and same-dialect
  `ENUM`/`SET` member lists (`max_length 7 vs 0`) ([#170]). The parser contract now
  emits `datetime_precision`, `is_unsigned`, `display_width`, and `enum_values`,
  and the dead ENUM length proxy is replaced by the rendered `ENUM(...)`
  comparison (with a guard that flags an enum parsed without its members).

## [0.12.0] - 2026-06-17

### Added

- **Config wizard** ([#160]) — `smt init` (and TUI `/init`) for guided
  `config.yaml` creation, replacing copy-and-hand-edit of the example. A
  UI-agnostic core (`internal/wizard`) defines the step/field list once;
  `RenderYAML()` emits clean commented YAML, and the written file is validated as
  the same artifact it produces.
- **Live-target sync planner** ([#69]) — the drift/sync path introspects the
  live target for a three-way source / desired / existing diff.
- **Canonical type follow-ups** — a first-class **Spatial** kind for
  geography/geometry ([#121]), warnings for approximate/lossy type conversions
  ([#122]), and routing the drift / AI-review comparator through the canonical
  type IR ([#123]).
- **`smt snapshot list`** ([#159]) — list stored source-schema snapshots (id,
  source type, schema, table count, captured-at), newest first, with `--limit`
  (default 50). Surfaces the existing `schema_snapshots` baselines that `smt
  snapshot` writes and `smt sync` consumes; read-only.

### Fixed

- Multi-expression AI splice loop ([#141]).

### Removed

- **Dead DMT-era state-DB tables and checkpoint APIs** ([#158]). The SQLite
  state DB no longer creates the `tasks`, `task_outputs`, `transfer_progress`,
  or `table_sync_timestamps` tables — they backed DMT's row-transfer pipeline
  (parallel workers, chunk-level resume, date-based incremental sync) and were
  never written by SMT, which runs DDL. The corresponding `StateBackend` /
  `State` / `FileState` methods (task tracking, transfer progress, run-resume,
  sync watermarks) and the `Task` / `TransferProgress` / `TaskWithProgress`
  types are removed. `smt history <run>` is unchanged (its task section was
  always empty). Forward-compat: existing `~/.smt` state DBs keep the orphan
  tables as harmless empties — there is no DROP migration, and a pre-existing DB
  opens and works unchanged.
- **DMT-era `migration_defaults` keys dropped from the secrets file** ([#156]).
  The global `migration_defaults` block in `~/.secrets/smt-config.yaml` no longer
  carries data-transfer tuning that SMT (a schema tool) never consumed:
  `workers`, `max_memory_mb`, `read_ahead_buffers`, `write_ahead_writers`,
  `parallel_readers`, `strict_consistency`, `sample_validation`, `sample_size`,
  `checkpoint_frequency`, `max_retries`, `history_retention_days`, `ai_adjust`,
  and `ai_adjust_interval`. The v1-supported shape is `max_source_connections`,
  `max_target_connections`, `create_indexes`, `create_foreign_keys`,
  `create_check_constraints`, and `data_dir`. Existing secrets files that still
  list a removed key load fine — the key is ignored and a single warning names
  the dropped keys (warn-and-ignore, not a hard failure). `smt init-secrets`
  emits only the supported shape.

## [0.11.0] - 2026-06-14

Headline: **optional AI failure assistance** — when SMT's deterministic renderer
hits something it can't translate, the AI can now help, while never authoring
the DDL SMT applies. All features are opt-in and advisory; executable DDL stays
deterministic.

### Added

- **AI failure diagnosis** ([#131]) — `ai_review.diagnose_failures`. On a schema
  extraction or DDL-render failure (which aborts before any DDL exists, so the
  verifier never sees it), the AI prints user-facing guidance (cause +
  suggestions). Strictly advisory: it never generates, patches, or retries DDL,
  and never changes the run's outcome.
- **AI-assisted fix suggestions** ([#134]) — `ai_review.suggest_fixes` (opt-out;
  defaults to `diagnose_failures`). On a render failure caused by one
  unsupported expression (a column `DEFAULT` or a `CHECK` predicate), the AI
  translates *only that expression* and SMT splices it into its own
  deterministic DDL — the AI never authors a whole table. Written to a clearly
  labeled `schema.suggested.sql` for review; never to `schema.sql`.
  - Deterministic verification: a structural injection guard plus a
    default-class equivalence check stamp each suggestion `[OK]` or `[REVIEW]`.
  - `--apply-suggested` (loud, off by default) splices the fix into the plan and
    continues instead of aborting — the only path by which AI-authored content
    reaches `schema.sql` / the applied DDL, and it is marked inline.

### Changed

- AI diagnosis box output wraps instead of truncating, so long guidance is
  readable ([#133]).

## [0.10.1] - 2026-06-14

### Fixed

- **MSSQL→PostgreSQL render no longer fails on the `CONVERT(date, <now>)` date
  default** ([#127]). A valid, common SQL Server "today's date" default such as
  `DEFAULT (CONVERT(date, GETDATE()))` previously aborted deterministic
  rendering with `unsupported SQL expression function "CONVERT"` — before any
  DDL existed, so `ai_review` could not help. It now maps to `CURRENT_DATE`
  (UTC now-family to `(CURRENT_TIMESTAMP AT TIME ZONE 'UTC')::date`), and the
  drift / AI-review comparator classifies the idiom as the `current_date` class
  so `create --apply` and `drift` are clean. Any other `CONVERT(...)` form still
  fails rather than being silently reinterpreted.

### Changed

- Dropped the `darwin-amd64` (Intel Mac) build target ([#126]); macOS binaries
  are Apple Silicon (arm64) only.

## [0.10.0] - 2026-06-14

Headline: **SMT's executable DDL is now fully deterministic — generated by Go,
not an AI model.** AI is optional and advisory only (parse + deterministic
compare); it never authors or patches executable DDL.

### Added

- **Deterministic DDL generation** for MSSQL / PostgreSQL / MySQL ([#57]).
  `create` preview and `apply` share one render pipeline, so `schema.sql` is
  exactly what apply executes.
- **Canonical type IR** ([#62]) — one `source → canonical → target` type mapper
  (`internal/canonical`) shared by all three renderer targets, replacing the
  per-target type switches.
- **Schema drift detection** — `smt drift` introspects the live target and
  reports a three-way source / desired / existing diff with cross-dialect column
  equivalence ([#69]).
- **Deterministic run manifest** with renderer/source version fingerprints
  ([#64]); golden + stability tests for sync plans ([#71]); a `type_smoke`
  boundary-type fixture per dialect ([#46]).
- **Type fidelity**: end-to-end fractional-second datetime precision, preserved
  MySQL LOB capacity, MySQL `TIMESTAMP` / `tinyint(1)` same-dialect, and pg
  `timestamptz` → MSSQL `DATETIMEOFFSET`.

### Changed

- **Optional AI review reframed** ([#58]): AI parses the already-rendered DDL
  and a deterministic Go comparator judges equivalence — it no longer authors
  DDL. Cross-model review via `ai_review.model`; provider failure fails closed;
  deprecated `ai_verify` config keys warn at load.
- Migrated the lint config to golangci-lint v2 (now tracked in the repo).

### Removed

- AI-authored schema DDL paths and the validate-and-retry loop around them.
- Dead DMT-era AI tuning config and checkpoint tuning-history plumbing.

Releases before 0.10.0 are listed on the
[GitHub releases page](https://github.com/johndauphine/smt/releases). Full
history since v0.9.0:
[`v0.9.0...v0.10.0`](https://github.com/johndauphine/smt/compare/v0.9.0...v0.10.0).

[1.6.0]: https://github.com/johndauphine/smt/releases/tag/v1.6.0
[1.5.0]: https://github.com/johndauphine/smt/releases/tag/v1.5.0
[1.4.0]: https://github.com/johndauphine/smt/releases/tag/v1.4.0
[1.0.0]: https://github.com/johndauphine/smt/releases/tag/v1.0.0
[0.12.1]: https://github.com/johndauphine/smt/releases/tag/v0.12.1
[0.12.0]: https://github.com/johndauphine/smt/releases/tag/v0.12.0
[0.11.0]: https://github.com/johndauphine/smt/releases/tag/v0.11.0
[#175]: https://github.com/johndauphine/smt/issues/175
[#167]: https://github.com/johndauphine/smt/issues/167
[#141]: https://github.com/johndauphine/smt/issues/141
[#160]: https://github.com/johndauphine/smt/issues/160
[#121]: https://github.com/johndauphine/smt/issues/121
[#122]: https://github.com/johndauphine/smt/issues/122
[#123]: https://github.com/johndauphine/smt/issues/123
[0.10.1]: https://github.com/johndauphine/smt/releases/tag/v0.10.1
[0.10.0]: https://github.com/johndauphine/smt/releases/tag/v0.10.0
[#131]: https://github.com/johndauphine/smt/issues/131
[#133]: https://github.com/johndauphine/smt/pull/133
[#134]: https://github.com/johndauphine/smt/issues/134
[#145]: https://github.com/johndauphine/smt/issues/145
[#146]: https://github.com/johndauphine/smt/issues/146
[#147]: https://github.com/johndauphine/smt/issues/147
[#148]: https://github.com/johndauphine/smt/issues/148
[#149]: https://github.com/johndauphine/smt/issues/149
[#150]: https://github.com/johndauphine/smt/issues/150
[#151]: https://github.com/johndauphine/smt/issues/151
[#152]: https://github.com/johndauphine/smt/issues/152
[#153]: https://github.com/johndauphine/smt/issues/153
[#154]: https://github.com/johndauphine/smt/issues/154
[#155]: https://github.com/johndauphine/smt/issues/155
[#156]: https://github.com/johndauphine/smt/issues/156
[#157]: https://github.com/johndauphine/smt/issues/157
[#158]: https://github.com/johndauphine/smt/issues/158
[#159]: https://github.com/johndauphine/smt/issues/159
[#177]: https://github.com/johndauphine/smt/issues/177
[#247]: https://github.com/johndauphine/smt/issues/247
[#46]: https://github.com/johndauphine/smt/issues/46
[#57]: https://github.com/johndauphine/smt/issues/57
[#58]: https://github.com/johndauphine/smt/issues/58
[#62]: https://github.com/johndauphine/smt/issues/62
[#64]: https://github.com/johndauphine/smt/issues/64
[#69]: https://github.com/johndauphine/smt/issues/69
[#71]: https://github.com/johndauphine/smt/issues/71
[#126]: https://github.com/johndauphine/smt/pull/126
[#127]: https://github.com/johndauphine/smt/issues/127
[#168]: https://github.com/johndauphine/smt/issues/168
[#169]: https://github.com/johndauphine/smt/issues/169
[#170]: https://github.com/johndauphine/smt/issues/170
