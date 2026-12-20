# SMT CLI Reference

This is the v1 CLI surface contract. Items marked `stable` will not be removed
or renamed in 1.x without a deprecation cycle. Items marked `experimental` may
change in any 1.x release.

## Global Flags

| flag | status | description |
|---|---|---|
| `--config`, `-c` | stable | Path to `config.yaml`. |
| `--profile` | stable | Profile name stored in SQLite; overrides `--config`. |
| `--state-file` | stable | Use a YAML state file instead of SQLite for headless runs. |
| `--log-format` | stable | `text` or `json`. |
| `--verbosity` | stable | `debug`, `info`, `warn`, or `error`. |
| `--shutdown-timeout` | stable | Grace period for signal-triggered shutdown. |
| `--help`, `-h` | stable | Show help. |
| `--version`, `-v` | stable | Show the binary version. |

## Commands

| command | status | description |
|---|---|---|
| `smt init` | stable | Create a `config.yaml` with the guided wizard. |
| `smt create` | stable | Extract source schema and generate matching target DDL. |
| `smt sync` | stable | Diff source schema against the target and optionally apply ALTERs. |
| `smt drift` | stable | Report read-only drift between desired and live target schema. |
| `smt snapshot` | stable | Capture the current source schema as a sync baseline. |
| `smt snapshot list`, `smt snapshot ls` | stable | List stored source-schema snapshots. |
| `smt health-check` | stable | Test configured database connections. |
| `smt profile save` | stable | Save an encrypted profile from a config file. |
| `smt profile list` | stable | List saved encrypted profiles. |
| `smt profile delete` | stable | Delete a saved encrypted profile. |
| `smt profile export` | stable | Export a saved profile to a config file. |
| `smt init-secrets` | stable | Create the global secrets-file template. |
| `smt history` | stable | List schema operation history or show one run. |

## Command Flags

### Opt-in fidelity profiles

The `--fidelity legacy|checked|strict` flag is available on `create`,
`drift`, and `sync`. It overrides `schema_generation.fidelity_profile` only when
explicitly supplied. An omitted or empty setting preserves legacy SQL and
behavior. Existing configuration and saved profiles continue to load.

Checked and strict initially support SQL Server to PostgreSQL. Checked adds
tinyint range and bounded varbinary byte-length constraints, translates literal
binary defaults deterministically, and reports unresolved source semantics.
Strict rejects plans containing unresolved findings before returning executable
SQL. It is a gate over assessed metadata, not a guarantee of complete emulation.
Both profiles reject unsupported binary default expressions and unsupported
dialect pairs. AI-authored `--apply-suggested` SQL is refused with these profiles.

```sh
smt create --fidelity checked --out reviewed.sql
smt drift --fidelity checked
smt sync --fidelity checked
```

Use the same profile for generation and subsequent drift/sync. Checked/strict
create/apply refuses existing tables rather than trusting their names. Live sync
supports new tables and a verified no-op against an existing checked schema
within the assessed comparison scope. Existing tables with managed source CHECK
predicates or managed filtered indexes on either side return an explicit
cannot-verify error, even when names, counts or predicate text match. Their
cross-dialect predicate equivalence has not been established. The
`migration.create_check_constraints` and `migration.create_indexes` settings
control whether these source side objects are managed. Generated fidelity checks
are always assessed; unexplained target checks retain their conservative drift
and sync handling when source check management is disabled.
Detected changes to existing tables, missing or altered generated checks, profile
transitions, and snapshot-based opt-in sync refuse before producing a partial
plan. A check must have the expected name, predicate, and validated catalog
status; a naming prefix alone does not establish ownership. See the
[sync contract](sync-contract.md) and [public API scope](public-fidelity-api.md).

A checked no-op covers the supported comparisons. It does not establish
cross-dialect computed-expression equivalence; computed-column assessment
continues to report that unresolved behavior, and strict refuses it.


### `smt init`

| flag | status | description |
|---|---|---|
| `--out`, `-o` | stable | Output path; default `config.yaml`. |
| `--force`, `-f` | stable | Overwrite an existing file. |
| `--print` | stable | Write config YAML to stdout instead of a file. |
| `--non-interactive`, `-y` | stable | Do not prompt; use flags and defaults. |
| `--health-check` | stable | Test connections after writing. |
| `--save-profile` | stable | Save the result as an encrypted profile. |
| `--source.type` | stable | Source engine. |
| `--source.host` | stable | Source host. |
| `--source.port` | stable | Source port. |
| `--source.database` | stable | Source database. |
| `--source.user` | stable | Source user. |
| `--source.password_mode` | stable | Source password storage mode. |
| `--source.password` | stable | Source password value or reference. |
| `--source.schema` | stable | Source schema. |
| `--target.type` | stable | Target engine. |
| `--target.schema` | stable | Target schema. |
| `--target.configure` | stable | Whether to include target connection fields. |
| `--target.host` | stable | Target host. |
| `--target.port` | stable | Target port. |
| `--target.database` | stable | Target database. |
| `--target.user` | stable | Target user. |
| `--target.password_mode` | stable | Target password storage mode. |
| `--target.password` | stable | Target password value or reference. |
| `--unknown_type_policy` | stable | Unknown source type policy. |
| `--ai_review` | stable | Enable optional AI review. |
| `--ai_review.mode` | stable | AI review mode. |
| `--ai_review.model` | stable | Secrets-file provider entry for AI review. |
| `--ai_review.diagnose_failures` | stable | Enable AI failure diagnosis. |
| `--ai_review.suggest_fixes` | stable | Enable AI expression-fix suggestions. |
| `--migration` | stable | Include migration override fields. |
| `--migration.include_tables` | stable | Include-table globs. |
| `--migration.exclude_tables` | stable | Exclude-table globs. |
| `--migration.create_indexes` | stable | Create non-PK indexes. |
| `--migration.create_foreign_keys` | stable | Create foreign keys. |
| `--migration.create_check_constraints` | stable | Create CHECK constraints. |
| `--slack` | stable | Enable Slack notifications in config. |
| `--slack.webhook_var` | stable | Environment variable holding the Slack webhook URL. |
| `--slack.channel` | stable | Slack channel. |
| `--slack.username` | stable | Slack username. |
| `--profile.name` | stable | Profile name in generated config. |
| `--profile.description` | stable | Profile description in generated config. |

### `smt create`

| flag | status | description |
|---|---|---|
| `--apply` | stable | Execute generated DDL against the target. |
| `--out`, `-o` | stable | Output file when not applying; default `schema.sql`. |
| `--source-schema` | stable | Override source schema from config. |
| `--target-schema` | stable | Override target schema from config. |
| `--generation` | experimental | Select `auto`, `hybrid`, `ai` or `deterministic`. With migration roles, `auto` selects `hybrid`. |
| `--source-ddl` | experimental | Read a SQL file for whole-script rehearsal with `--generation ai`. |
| `--draft-only` | experimental | Produce an inert whole-script draft with `--generation ai`. |
| `--apply-suggested` | experimental, deprecated | Include marked, unverified AI expressions in a deterministic preview for manual review. Incompatible with `--apply`. Scheduled for removal in the next major version. |

### `smt sync`

| flag | status | description |
|---|---|---|
| `--against` | stable | Baseline to diff against: `target` (default; introspect the live target) or `snapshot` (latest stored snapshot; offline planning, target connection only for `--apply`). |
| `--apply` | stable | Execute ALTERs against the target. |
| `--out`, `-o` | stable | Output file when not applying; default `migration.sql`. |
| `--allow-data-loss` | stable | Permit data-loss-risk statements while applying. |
| `--save-snapshot` | stable | Save the source schema as the next baseline after successful sync. |

### `smt drift`

| flag | status | description |
|---|---|---|
| `--fail-on-destructive-only` | stable | Exit non-zero only for destructive drift. |

### `smt snapshot`

| flag | status | description |
|---|---|---|
| `--out`, `-o` | stable | Also write snapshot JSON to this path. |

### `smt snapshot list`

| flag | status | description |
|---|---|---|
| `--limit`, `-n` | stable | Maximum snapshots to show; default `50`. |

### `smt profile`

| subcommand | flag | status | description |
|---|---|---|---|
| `save` | `--name`, `-n` | stable | Profile name; defaults to config filename. |
| `delete` | `--name`, `-n` | stable | Profile name to delete. |
| `export` | `--name`, `-n` | stable | Profile name to export. |
| `export` | `--out`, `-o` | stable | Output path; default `config.yaml`. |

### `smt init-secrets`

| flag | status | description |
|---|---|---|
| `--force`, `-f` | stable | Overwrite an existing secrets file. |

### `smt health-check` and `smt history`

| command | flag | status | description |
|---|---|---|---|
| `health-check` | none | stable | Uses global flags only. |
| `history` | `--run` | stable | Show details for a specific run ID. |

## Exit Codes

| code | meaning |
|---:|---|
| `0` | Success. |
| `1` | Configuration, YAML, JSON, or command-line contract error. |
| `2` | Connection, authentication, pool, DNS, or network error. |
| `3` | Schema operation failed. |
| `4` | Validation error. |
| `5` | Cancelled by signal or context cancellation. |
| `6` | State DB, checkpoint, profile, or run-history error. |
| `7` | File I/O error. |
| `8` | Drift detected by `smt drift` (domain result, not an execution error). |

`smt drift` is the only stable command that uses a non-error status for a
domain result: `0` means no drift, `8` means drift detected. Other commands map
errors through the shared exit-code classifier above.

## Experimental AI migration

`smt create --generation auto|ai|deterministic|hybrid` selects the
generation mode. The CLI overrides `schema_generation.mode`. In `auto`
(the default), a well-formed `ai_migration` block selects experimental
`hybrid`. Without migration roles, `auto` selects `deterministic`. The TUI
always uses deterministic generation. Provider credentials and legacy
review settings alone do not opt in. Hybrid follows the AI rules
(an `ai_migration` block, `--lab-trust`, `--allow-cloud` for remote
roles, no `--apply`) and also refuses `--draft-only` and `--source-ddl`,
because it needs native scratch and a live source catalog. See
[hybrid generation](experimental-ai-migration.md#hybrid-generation).
Existing configurations and saved profiles that rely on whole scripts
should pin `schema_generation.mode: ai` or use `--generation ai`.
SMT never switches modes to work around a refusal.

Set the independent trust path using `--lab-trust FILE` or
`SMT_AI_LAB_TRUST`, then use ordinary `smt create`. The explicit flag wins.
Normal rehearsal requires both attested scratch slots. A metadata-only
`--generation ai --draft-only` records inert evidence without scratch slots, scratch
credentials, or checkpoint writes. All remote roles require per-invocation
`--allow-cloud`. AI mode refuses apply, legacy AI review or fixes, opt-in
fidelity, and lossy fallback. See the [operator guide](experimental-ai-migration.md)
and [feature matrix](experimental-ai-feature-matrix.md).

Use `smt create --generation ai --source-ddl FILE` with a dialect-only `source.type` to
rehearse an operator-supplied schema SQL file. It requires both scratch
slots and rejects live connection details, table filters, `--source-schema`,
drafts and deterministic mode. See [file input and accepted DDL](experimental-ai-migration.md#use-a-source-sql-file).

`smt create --generation deterministic --verify` rehearses SMT's own
deterministic DDL in the attested scratch labs instead of writing or
applying it. The configured test author writes and freezes the suite, and
no translator is described or called. It needs the same `ai_migration`
block, lab trust and, for a remote test author, `--allow-cloud`. It refuses
`--apply`, `--apply-suggested`, `--draft-only`, `--source-ddl`, the TUI,
legacy AI review or fixes, opt-in fidelity and lossy fallback. See
[verify the deterministic renderer](experimental-ai-migration.md#verify-the-deterministic-renderer).

Ordinary AI create saves exact verified SQL under its private run directory.
Use `--out FILE` for an explicit export after successful verification.
Drafts, differences and errors preserve an existing file. Set
`ai_migration.required_operations` to declare scope. Omission selects inserts.

| Command | Inputs |
|---|---|
| `smt ai report` | `--run ID` with optional `--data-dir`, or `--bundle FILE_OR_DIRECTORY`. Use `--json` for machine-readable output. Optional `--digest` or `--verify-key` authenticates evidence. |
| `smt ai replay` | The same evidence selector, plus an independent digest or verification key and the independent trust path for fresh scratch. Optional `--evidence-key` signs the new evidence. |

Report ignores migration configuration, provider credentials and trust.
Replay uses fresh scratch and the frozen bytes, scope and tests. It needs no
provider credentials. Both commands default to `~/.smt` for `--run`, so pass
a custom `--data-dir` explicitly when create used one. Report can inspect a
recorded failure with exit 0. Create and replay return exit 4 for differences
or insufficient evidence. A requested draft can exit 0 without a rehearsal
verdict. An authenticated replay requires a previously selected script.
See [operational exits](experimental-ai-migration.md#scope-exit-codes-and-handling-evidence).
