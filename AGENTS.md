# Repository Agent Guide

## Experimental migration handoff

The [AI-first design record](docs/ai-schema-verification-plan.md) captures
the owner's decisions and original milestones. For the current experimental
commands and constraints, use the [operator guide](docs/experimental-ai-migration.md),
the [feature matrix](docs/experimental-ai-feature-matrix.md), and the
[qualification contract](docs/live-acceptance.md#experimental-ai-scratch-acceptance).
Resume implementation from the relevant topic branch and its verified
checkpoint. The scratch-only policy below governs implementation.

For AI migration acceptance, SMT must run unattended after configuration
and lab provisioning. Keep retries, feedback and candidate selection inside
SMT. Report first-attempt passes, automatic recoveries and failures separately.
Preserve failed attempts. Outside guidance, edited SQL, hand-picked responses
or retried individual directions count as assisted diagnostics. Use a fresh
[full CRM run](docs/live-acceptance.md#full-15-table-crm-acceptance) to
establish autonomous results.

## Project orientation

SMT is a schema migration tool. It introspects a source database, renders
target-dialect schema DDL, reports drift, and plans incremental schema changes.
It is schema-only: do not add DMT-style row transfer, chunking, worker pools, or
runtime transfer tuning.

The released v1 architecture is deterministic. PostgreSQL, SQL Server, and
MySQL are supported as CLI sources and targets. The public `schema` package also
exposes explicitly capability-gated DDL APIs for additional dialects.

Important areas:

- `cmd/smt/`: CLI entry point.
- `internal/driver/`: driver interfaces, registry, introspection, and execution.
- `schema/canonical/`: source type to canonical type mapping.
- `internal/expr/`: dialect-neutral default and check expression handling.
- `internal/ddl/`: deterministic create-plan rendering.
- `internal/schemadiff/`: snapshots, drift, structural diffs, and sync plans.
- `internal/orchestrator/`: plan construction, optional review, and execution.
- `schema/`: stable public deterministic DDL API.
- `testdata/crm/`: cross-database fidelity fixtures and acceptance tooling.
- `docs/`: CLI, sync, recovery, public API, compatibility, and release contracts.

Read `README.md` for user-facing behavior and `CLAUDE.md` for deeper
architecture notes. Treat current code and focused contract docs as authoritative
if historical design notes disagree.

## Build and verification

The module requires the Go toolchain version declared in `go.mod` (currently
Go 1.25.7).

```text
make build       Build ./smt from ./cmd/smt
make test        Run the full Go test suite verbosely
make test-short  Run tests with -short
make fmt         Format all Go packages
make lint        Run golangci-lint
make check       Run formatting, then the full test suite
```

For a focused test, use:

```text
go test ./path/to/package -run TestName
```

CI runs the hermetic unit suite, race detector, lint, CLI build, and live CRM
database matrix. Prefer the smallest relevant test while iterating, then broaden
verification in proportion to the change. The remaining live database and live
AI suites are explicit acceptance gates, not ordinary unit tests; follow
`docs/live-acceptance.md` and run them only when the task requires those
external systems.

Go code must be `gofmt`-clean. Tests normally live beside the package they
exercise. Update golden files only for an intentional, reviewed behavior change.

## Architecture guardrails

- Executable DDL for production and normal SMT paths belongs to deterministic
  Go renderers. AI may parse or review a completed plan and diagnose failures.
  The [experimental scratch policy](#experimental-ai-scratch-execution) defines
  the scratch-only exception for complete AI-authored candidate bytes and,
  in hybrid mode, for validated model fragments.
- Keep preview and apply on the same rendered plan. Generated `schema.sql` and
  `migration.sql` are operational review artifacts, not alternate sources of
  renderer behavior.
- Put type translation in the canonical mapping pipeline and expression
  translation in `internal/expr`; do not scatter dialect string rewrites through
  the CLI or orchestrator.
- Preserve source-dialect context and exact schema metadata: length,
  precision/scale, nullability, identity, defaults, timezone semantics,
  computed columns, constraints, and index details.
- Fail explicitly for unknown or unsupported operations. Do not emit
  plausible-looking SQL that weakens fidelity or bypasses capability checks.
- Keep identifier normalization centralized through the existing driver helper.
- Driver registration uses `init()` plus the applicable blank imports in
  `internal/pool/factory.go` and `internal/config/config.go`; a new CLI database
  driver needs both pieces.

When deterministic output changes for the same input, assess
`internal/ddl.RendererVersion`, manifests, compatibility tests, and SQL goldens.
The v1 persistence policy in `docs/v1-compatibility.md` applies to state,
snapshots, manifests, and renderer versions.

### Experimental AI scratch execution

The experimental AI migration mode may execute only two kinds of candidate.
In whole-script mode it is the exact bytes of a complete candidate parsed and
validated for the chosen engine and namespace. In hybrid mode it is a
candidate composed by SMT. Every byte outside the gap sites comes unchanged
from the deterministic renderer. Each model fragment passes the fragment
grammar for its gap kind and target, and is placed verbatim at its gap site.
In both modes SMT records the exact bytes it executes, and replay executes
those same bytes. Execution is confined to administrator-designated scratch
environments, with independent attestation of identities, scoped privileges
and isolation. The mode requires phase-specific preflight, consent before
remote disclosure, restricted sessions, confirmed cleanup and model-free
replay of a verified candidate. The normal deterministic DDL policy continues
to govern production paths. AI migration has no deployment connection or
apply operation.

The experimental CLI and Go workflow enforce this reviewed boundary through
independent administrator trust, verified transport, durable lease records
and exact candidate validation. Qualify engine pairs with dedicated synthetic
labs before making any support claim. Hybrid mode is experimental: `smt create --generation hybrid`
runs it under the same rules, and phase 5 qualifies it. The
[hybrid AI migration plan](docs/hybrid-ai-migration-plan.md) describes it.

## Contribution and safety principles

- Always do implementation work on a dedicated topic branch, never directly on
  `main` or `master`. Reuse the appropriate current task branch, or create a
  descriptive `codex/` branch before editing. Do not switch away from unrelated
  work or overwrite it.
- Commit documentation-only changes directly on `main` and push them to
  `origin/main`. This is the owner's standing authorization for
  documentation-only pushes. `main` accepts a commit only after its required
  checks have passed on that commit in a pull request. Checks from a manual
  workflow dispatch do not count. Push the commit to a branch, open a pull
  request into `main`, and fast-forward `main` to that exact commit once every
  required check passes. GitHub then marks the pull request as merged. Never
  bypass branch protection.
- Keep code and tests, along with documentation that accompanies them, on the
  implementation topic branch. Review and verify both kinds of changes before
  committing.
- Commit completed, reviewed work on the appropriate branch after verification.
  This is the user's standing authorization for local commits unless the user
  explicitly asks to leave work uncommitted. Keep commits scoped and report the
  branch, commit, validation, and any remaining gates.
- Gate every merge on a successful review of the current candidate. Resolve all
  blocking review findings and pass the required checks before merging. Review
  approval for an older revision does not cover subsequent substantive changes;
  obtain a fresh review of those changes. User authorization to merge does not
  waive this review gate.

- Preserve public `schema` API compatibility. Additive capability interfaces are
  preferred; unsupported dialect features should return typed errors.
- Keep schema diffing structural and deterministic. Risk labels and
  `--allow-data-loss` gating are part of the sync contract.
- Add regression tests for renderer and mapping fixes, including source/target
  dialect combinations affected by the change. Counts alone are not sufficient
  for schema fidelity; use the CRM metadata checks when relevant.
- Treat apply commands, data-loss flags, fixture loading, database teardown,
  snapshot/profile deletion, and other external state changes as explicit
  operations. Do not run them unless the task authorizes that scope.
- Never commit credentials, local configuration, state databases, runtime
  `schema.sql`/`migration.sql` artifacts, or acceptance outputs. Follow
  `.gitignore` and update tracked examples when configuration contracts change.
- Keep changes scoped and preserve unrelated user work. Apart from the
  documentation-only push described above, pushing, publishing, merging, and
  releasing still require the user's explicit request.
