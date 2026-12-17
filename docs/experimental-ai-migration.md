# Experimental AI migration

AI create produces evidence and a proposed script. Its scratch sessions have
no production target connection. The released deterministic command, review
settings, and schema package continue to have their established behavior.
The TUI keeps deterministic generation.

Support is experimental. All nine directions have a numeric rehearsal
candidate. PostgreSQL to PostgreSQL also admits a bounded mixed-type
catalog. Native qualification is pending for every direction. MySQL rehearsal
requires an independently attested, slot-only InnoDB identity view and
metadata locks for cleanup.

## Select a mode

A migration config includes a metadata-only source, a target dialect and
optional schema descriptor, and an explicit migration provider configuration.
With an explicit deterministic pin, ordinary create stays deterministic.
AI mode refuses deployment host, database, user, password, apply flags, opt-in
fidelity, and legacy AI diagnostics or suggestions.

```yaml
source:
  type: mssql
  host: source.example.invalid
  port: 1433
  database: source_catalog
  schema: dbo
  user: schema_reader
  password: "${env:SMT_SOURCE_SCHEMA_PASSWORD}"
target: {type: postgres, schema: public}
ai_migration:
  translator: {provider: openai-translation, reasoning: low}
  test_author: {provider: local-tests}
  target_version: "16.5"
  required_operations: [insert]
  max_attempts: 3
  max_output_tokens: 8192
  scratch: {source: mssql-lab, target: postgres-lab}
```

Use named provider entries in the existing SMT secrets file. Configure
explicit model IDs. The supported transports are OpenAI Responses and
LM Studio's chat completions endpoint. LM Studio is locally classified only
for a literal loopback address. OpenAI Responses sets storage off. Both
transports disable redirects and fail closed when the response is truncated
or refused. Every remote role, including a remote draft role, requires
`--allow-cloud` for the exact resolved endpoint. SMT shows these destinations
before either role sends schema facts. The source metadata projection
excludes application rows, raw catalog definitions, connection strings,
credentials, and driver messages. Schema names and exact numeric defaults
are part of the disclosed schema scope.

## Independent administrator trust

Supply `--lab-trust /absolute/private/admin-trust.json`. This file is separate
from migration YAML and encrypted profiles. Use an administrator-owned,
owner-private file. The administrator records the physical identities from
the designated servers and provisions the restricted accounts and empty
scratch namespaces. The application checks both certificate trust and the
database identity and privilege claims before a model call. Production
source identities and addresses must appear in the protected inventory for
a verified plan. Include any other protected servers and addresses. Scratch
slots may not sit on a protected server.

The manifest is JSON. These are its fields. Names are case sensitive where
the engine requires it, and all identity strings use the engine's actual
reported values.

| Object | Fields |
|---|---|
| Manifest | `Version` with value `1`, `Metadata`, `Labs`, `SourceAlias`, `TargetAlias`, `JournalDirectory`, `SourceCredentials`, `TargetCredentials` |
| `Metadata` | `Resource`, `Route`, `Namespace`, `NamespaceID`, `Principal`, `User`, `Version` |
| `Labs` | `Version` with value `1`, `Source`, `Target`, `Protected` as resource identities, `ProtectedAddresses` as IP addresses with ports |
| Each lab | `Resource`, `Route`, `Namespace`, `NamespaceID`, `MarkerSHA256`, `Version`, `BuilderPrincipal`, `WriterPrincipal`, `BuilderUser`, `WriterUser`, plus `MySQLIdentity` for MySQL |
| Resource identity | `Engine`, `Server`, `DatabaseID`, `Database` |
| Verified route | `Address` as a pinned IP and port, `ServerName` as the certificate name, `SPKISHA256` as hex, `RootPEM` as base64-encoded CA PEM bytes |
| Each credential object | `Builder` and `Writer`, both whole references such as `${env:SMT_LAB_BUILDER_PASSWORD}` or `${file:/private/lab-writer-password}` |

For PostgreSQL, use the physical system identifier and database and schema
OIDs. For SQL Server, use the reported server name and database and schema
IDs. A MySQL draft metadata reader uses the server UUID and the database and
schema names. Version strings must match the server's reported version.
The existing [scratch acceptance contract](live-acceptance.md#experimental-ai-scratch-acceptance)
describes the read-only administrator marker table. `MarkerSHA256` is the
hex SHA-256 of the marker text published by the independent administrator.
Use a shared private absolute journal directory for processes using that lab.
A lease left behind by interrupted or uncertain work blocks reuse pending
administrator review.

The migration YAML's aliases select the corresponding trusted roles.
Host and credential overrides are not permitted for the scratch roles. The
metadata source uses a verified transport and a read-only catalog session.
For a static draft only, the manifest needs `Version` and `Metadata`; no
scratch accounts or lease directory are needed. The migration config must
supply `target_version` for the static validator.

## Create, report and replay

```sh
smt -c migration.yaml create --lab-trust /private/admin-trust.json
smt -c migration.yaml create --draft-only --lab-trust /private/admin-trust.json
smt ai report --run RUN_ID
smt ai replay --run RUN_ID --lab-trust /private/admin-trust.json --digest ORIGINAL_SHA256
```

Choose a private `--data-dir` or use the default state path. Each run keeps
`bundle.json`, `manifest.json`, `report.json`, and `report.md` under its own AI directory.
Verified runs include `selected.sql`. Drafts include `draft.sql`. Keep the
SHA-256 displayed by create separately from the saved run. Alternatively,
sign evidence using `--evidence-key` with a private Ed25519 PKCS#8 PEM key and
authenticate replay using `--verify-key` with its independently obtained
public PEM key. The key is not in the bundle. Report can read unsigned
evidence locally and labels it as a recorded outcome.

Set `ai_migration.required_operations` to a nonempty list of distinct
`insert`, `update`, and `delete` operations. Go callers set
`migration.Request.Scope.Required`. Omission selects insert-only. Update
and delete cases may insert their own setup rows in fresh scratch sessions.
A verified insert-only suite labels updates and deletes untested. Go callers
may also supply `Request.Holdouts`. These cases run against the selected
script after the correction loop. Their evidence appears in the report and
can lower its verdict. Both model roles are blind to the holdouts.

See the [versioned feature matrix](experimental-ai-feature-matrix.md) for
typed bindings, unsupported catalog features, and routine policy.

Cases with missing required evidence cannot earn verification. An existing
`--out` is preserved on drafts, differences, and operational errors. Replay opens only
fresh trusted scratch slots, uses the same frozen checks, and records a new
run. It reads neither model credentials nor a production source or target.
Neither reports nor replay apply SQL to the intended deployment database.
