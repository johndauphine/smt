# SMT v1.6.0 Release Checklist

## Current Release Status

The [v1.6.0 release page](https://github.com/johndauphine/smt/releases/tag/v1.6.0)
lists the publication date, binaries and checksums. The
[annotated tag](https://github.com/johndauphine/smt/tree/v1.6.0) identifies
the source revision. See the [changelog](../CHANGELOG.md#160---2026-12-18)
for upgrade notes and the [previous release](https://github.com/johndauphine/smt/releases/tag/v1.5.0)
for v1.5.0 artifacts.

## v1.6 Scope

The stable CLI surface is `init`, `create`, `sync`, `drift`, `snapshot`,
`snapshot list`, `health-check`, `profile`, `init-secrets`, and `history`.
Preview remains the default for deterministic create and sync. Applying DDL is explicit. See
[`docs/cli.md`](cli.md) for the command and flag contract.

The [fidelity profiles](cli.md#opt-in-fidelity-profiles) and
[`schema.NewFidelityRenderer`](public-fidelity-api.md) add opt-in checks for
SQL Server to PostgreSQL. Renderer version 23 preserves the full SQL
Server `tinyint` range on MySQL.
Regenerate saved plans before applying them after an upgrade.

The [experimental AI workflow](experimental-ai-migration.md) provides
drafts, scratch rehearsal, offline reporting and model-free replay.
Configured roles select hybrid for live metadata by default. Use
`--generation ai` for whole scripts, drafts and `--source-ddl`. Both
modes can test related tables in dependency order. AI generation refuses
deployment. The CLI and Go API support the scope documented in the
[feature matrix](experimental-ai-feature-matrix.md). The separate full CRM
fixture exercises additional types under a test-only policy.

The public [`schema`](public-ddl-api.md) package covers deterministic creation
of schemas/databases, tables, columns, indexes, standalone primary keys,
foreign keys, named unique constraints, and check constraints. `PlanCreate`
orders schema and table statements; callers render and order standalone side
objects explicitly.

The public evolution API renders typed, ordered batches for
schema/table/index/constraint drops, column add/drop/type/nullability/default
changes, and table truncation. PostgreSQL supports the complete current
evolution surface including explicit cascade; SQL Server and MySQL support the
non-cascade surface. SQLite and ClickHouse advertise their supported subsets.
Every unsupported request returns `*schema.UnsupportedFeatureError` rather
than silently dropping behavior or proposing a rebuild.

## Supported Artifacts

`make release-artifacts` builds:

- `smt-linux-amd64`
- `smt-darwin-arm64`
- `smt-windows-amd64.exe`

`make release-checksums` writes `dist/checksums.txt` with SHA-256 checksums for
the built artifacts.

Other platforms can build from source with Go 1.25.7 or later:

```bash
go build -trimpath -o smt ./cmd/smt
```

## First Run

Create a config and secrets file:

```bash
smt init
smt init-secrets
```

Required setup:

- `config.yaml` defines source/target database connection metadata.
- `~/.secrets/smt-config.yaml` stores AI provider keys, Slack webhook URL, and
  `encryption.master_key`.
- Generate the profile encryption key with `openssl rand -base64 32`.
- Keep real credentials out of the repository.

The default schema path does not use AI:

```yaml
schema_generation:
  mode: deterministic
ai_review:
  enabled: false
```

Optional AI review/advisory behavior is configured with `ai_review.enabled`,
`ai_review.model`, `ai_review.diagnose_failures`, and `ai_review.suggest_fixes`.
The deprecated 0.x `migration.ai_verify` and `migration.ai_verifier_model`
aliases are removed in v1.

## Install And Update

Download the artifact for the host OS/architecture, verify its checksum, mark it
executable on Unix-like systems, and put it on `PATH`:

```bash
shasum -a 256 -c checksums.txt
chmod +x smt-darwin-arm64
mv smt-darwin-arm64 /usr/local/bin/smt
```

To update, replace the existing binary with the newer artifact after verifying
the checksum. Config files, secrets, state DBs, snapshots, and run artifacts are
kept outside the binary and are not overwritten by installation.

## Release Commands

Use Go 1.25.7 outside any ambient workspace for the release gates.

```bash
export GOWORK=off GOTOOLCHAIN=go1.25.7
go test ./... -count=1
go test -race ./... -count=1
go vet ./...
golangci-lint run
go build -trimpath -o /tmp/smt-ci-build ./cmd/smt
```

Provision disposable test databases and configure the synthetic AI smoke
test as described in [live acceptance](live-acceptance.md). Check for all
nine CRM directions and confirm that none of the selected tests skipped.

```bash
make test-so2010
make test-crm-acceptance
make test-live-ai
```

Build artifacts and checksums from a clean checkout of the release commit.

```bash
VERSION=v1.6.0 make release-checksums
(cd dist && shasum -a 256 -c checksums.txt)
```

Keep local copies of the following files. Only the binaries and checksum
file belong on the public release.

- `dist/*`
- `.acceptance-artifacts/so2010/so2010_verification.json`
- `.acceptance-artifacts/crm/crm_acceptance_matrix.json`
- `.acceptance-artifacts/ai/live_ai_smoke.json`

## Publication

Confirm that review is complete and there are no unresolved release blockers.
Require Unit Tests, Race Tests, Lint, Build CLI and CRM Fixture Matrix to
pass on the release commit. Create the annotated `v1.6.0` tag on that
revision. Use the `CHANGELOG.md` section for 1.6.0 as the release body.
Verify the version string and check the SHA-256 digests again after
downloading the assets from GitHub.

## Experimental migration gate

Compile the tagged native harness and run the
[offline verification steps](experimental-ai-migration.md#recovery-and-local-verification).
Verify the documented trust examples, offline report, caller-owned Go example
and byte-for-byte export. Keep native lab results and credentials out of Git.

```bash
go test -tags smt_scratch_integration -c -o /tmp/smt-scratch.test ./experimental/migration
```

See [live acceptance](live-acceptance.md#experimental-ai-scratch-acceptance)
and the [feature matrix](experimental-ai-feature-matrix.md).
