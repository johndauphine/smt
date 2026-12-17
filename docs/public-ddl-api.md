# Public schema DDL API

`github.com/johndauphine/smt/schema` is the supported library surface for
deterministic schema, table, column, index, constraint, foreign-key, and
schema-evolution DDL. It uses SMT's existing renderer and canonical type
mapper; its input and result types do not expose `internal/*` packages or
database handles. It does not load a database driver or require a PostgreSQL
client dependency.

## Module consumption

Require the module as `github.com/johndauphine/smt`; the public canonical type
API is `github.com/johndauphine/smt/schema/canonical`. SMT declares Go 1.25.7,
so downstream consumers must use Go 1.25.7 or later. No `replace` directive is
needed after an SMT release is available.

```go
renderer, err := schema.NewRenderer(schema.Options{
    TargetDialect: "clickhouse",
    Schema:        "analytics",
    SourceDialect: "postgres",
})
if err != nil {
    return err
}

result, err := renderer.CreateTable(schema.Table{
    Name: "events",
    Columns: []schema.Column{
        {Name: "event_id", DataType: "bigint"},
        {Name: "attributes", DataType: "json", IsNullable: true},
    },
    PrimaryKey: []string{"event_id"},
})
if err != nil {
    return err
}
fmt.Println(result.SQL)
for _, warning := range result.Warnings {
    fmt.Println(warning.Reason)
}
```

For a complete create path, use `PlanCreate`. It returns ordered public
`schema.Statement` values (`create_schema`, then `create_table`) whose SQL can
be executed verbatim by the caller. SMT does not open a connection or choose
retry/concurrency policy for a plan.

```go
plan, err := renderer.PlanCreate([]schema.Table{tableA, tableB})
if err != nil {
    return err
}
for _, statement := range plan.Statements {
    if err := target.ExecRaw(ctx, statement.SQL); err != nil {
        return err
    }
}
```

The create plan deliberately contains only schema/database and table artifacts
(including inline primary keys). Use the standalone side-object methods after
the table statements in the execution order your application chooses:

```go
orders := schema.TableRef{
    Name: "orders",
    Columns: []schema.Column{
        {Name: "id", DataType: "bigint"},
        {Name: "email", DataType: "varchar", MaxLength: 255},
    },
}

// This is a unique index, not a UNIQUE constraint.
index, err := renderer.CreateIndex(orders, schema.Index{
    Name: "ix_orders_email", Columns: []string{"email"}, IsUnique: true,
})
if err != nil {
    return err
}

// A named UNIQUE constraint is a distinct database object.
unique, err := renderer.CreateUniqueConstraint(orders, schema.UniqueConstraint{
    Name: "uq_orders_email", Columns: []string{"email"},
})
if err != nil {
    return err
}

check, err := renderer.CreateCheckConstraint(orders, schema.CheckConstraint{
    Name: "ck_orders_id", Expression: "id > 0",
})
if err != nil {
    return err
}

foreignKey, err := renderer.CreateForeignKey(orders, schema.ForeignKey{
    Name:       "fk_orders_accounts",
    Columns:    []string{"account_id"},
    RefSchema:  "identity",
    RefTable:   "accounts",
    RefColumns: []string{"id"},
    OnDelete:   schema.ReferentialActionCascade,
    OnUpdate:   schema.ReferentialActionNoAction,
})
if err != nil {
    return err
}
for _, result := range []schema.Result{index, unique, check, foreignKey} {
    if err := target.ExecRaw(ctx, result.SQL); err != nil {
        return err
    }
}
```

`TableRef.Columns` is optional for named primary/unique constraints. Provide it
for a filtered-index predicate or check expression when source column types are
needed for deterministic translation (for example boolean conventions).
`CreatePrimaryKey` uses an explicit name when supplied, otherwise it derives
`pk_<table>` using the same deterministic naming convention as `CreateTable`.

`CreateForeignKey` adds one named standalone foreign key. `Columns` and
`RefColumns` are positional and must have the same non-zero length, so composite
keys are supported directly. The local table uses the renderer's configured
schema; set `RefSchema` to qualify the referenced table, or leave it empty to
use that same schema. `OnDelete` and `OnUpdate` use `ReferentialAction` values.
The empty value omits the clause, while `ReferentialActionNoAction` emits an
explicit `NO ACTION` clause. SQL Server rejects `RESTRICT`, and MySQL rejects
`SET DEFAULT`, with `*schema.UnsupportedFeatureError` rather than emitting
invalid target SQL.

## Schema evolution

`Renderer` also renders deterministic, typed schema-evolution batches:

- `DropSchema`, `DropTable`, `DropIndex`, and `DropConstraint`
- `AddColumn` and `DropColumn`
- `AlterColumnType` and `AlterColumnNullability`
- `SetColumnDefault` and `DropColumnDefault`
- `TruncateTable`

These methods return `schema.Batch`, not a database connection or an execution
plan. `Batch.Statements` are ordered and must be executed in order. The caller
retains transaction choice, retries, live-state checks, and error policy.

```go
orders := schema.TableRef{
    Name: "orders",
    Columns: []schema.Column{
        {Name: "id", DataType: "bigint"},
        {Name: "status", DataType: "varchar", MaxLength: 32, IsNullable: false},
    },
}

batch, err := renderer.SetColumnDefault(orders, schema.Column{
    Name: "status", HasDefault: true, DefaultExpression: "'pending'",
})
if err != nil {
    return err
}
for i, statement := range batch.Statements {
    if err := target.ExecRaw(ctx, statement.SQL); err != nil && !batch.IsBestEffort(i) {
        return err
    }
}
```

Some batches make an execution contract explicit. When
`Batch.RequiresSingleConnection` is true, execute every statement on one
physical connection. If a required statement fails, run `Batch.Cleanup` on
that same connection before returning the original failure. MySQL destructive
table operations use this contract to restore `FOREIGN_KEY_CHECKS`; SQLite
table drops use it to restore `PRAGMA foreign_keys`; and SQL Server replacement
defaults use it to drop the existing catalog-named default before adding the
deterministic replacement. SQLite truncation is rendered as `DELETE` followed
by an advisory `sqlite_sequence` cleanup; callers can identify that statement
with `Batch.IsBestEffort`.

`DropOptions.Cascade` and `TruncateOptions.Cascade` are never inferred.
PostgreSQL advertises the corresponding cascade capabilities; another dialect
returns `*schema.UnsupportedFeatureError` if asked to render them. The same
typed error is returned for every unsupported evolution operation rather than
silently proposing a table rebuild or degrading the requested operation.

Inspect evolution support independently of the existing fixed-layout create
capabilities:

```go
if renderer.SupportsEvolution(schema.EvolutionCapabilityAlterColumnType) {
    batch, err := renderer.AlterColumnType(orders, schema.Column{
        Name: "status", DataType: "varchar", MaxLength: 64, IsNullable: false,
    })
    // execute batch or handle err
    _ = batch
    _ = err
}
```

`Renderer.EvolutionCapabilities()` returns an extensible capability slice, so
future evolution features do not alter the exported `Capabilities` or
`Statement` struct layouts. PostgreSQL supports the complete current evolution
surface, including explicit cascade. MSSQL and MySQL support every current
operation except cascade. SQLite supports table/index drops, add/drop column,
and truncate; constraint drops, in-place type/nullability changes, and default
changes are explicitly unsupported. ClickHouse supports schema/table drops,
add/drop column, and truncate; index/constraint drops and in-place column
alteration/default changes are explicitly unsupported.

For the operations that render a full column definition (`AddColumn` and
`AlterColumnType`), provide the normal `Column` type metadata. PostgreSQL
nullability changes and all built-in default changes need only the fields their
SQL uses; SQL Server and MySQL nullability changes restate the type and require
`Column.DataType`. `SetColumnDefault` requires `Column.Name` and an explicit
default (`HasDefault` signals that a DEFAULT clause is present; set it when
`DefaultExpression` is intentionally empty to represent a bare `DEFAULT ''`
or similar zero-value clause rather than "no default").

`SourceDialect` is optional, but callers should set it whenever it is known:
some names have source-specific meanings, such as MySQL `TINYINT(1)` and
`TIMESTAMP`. `Column` includes the source type metadata needed by the public
canonical mapper: length, precision/scale, fractional-seconds precision,
unsignedness, enum values, and spatial metadata. Set `HasDefault` when an
empty `DefaultExpression` still represents a source `DEFAULT` clause.

## Dialects and capability checks

A new `schema.Registry` starts with these dialects and aliases:

| Dialect | Aliases | Schema/table/column | Secondary indexes | Standalone PK / named UNIQUE / CHECK / FK |
| --- | --- | --- | --- | --- |
| `postgres` | `postgresql`, `pg` | yes | yes | yes |
| `mssql` | `sqlserver`, `sql-server`, `sql_server` | yes | yes | yes |
| `mysql` | `mariadb`, `maria` | yes | yes | yes |
| `sqlite` | `sqlite3` | no schema / yes table-column | yes | no |
| `clickhouse` | `click-house` | database / yes table-column | no | no |

Inspect `renderer.Capabilities()` before using identities, defaults, computed
columns, a named schema, or a side-object feature. The side-object fields are
`SecondaryIndexes`, `StandalonePrimaryKeys`, `NamedUniqueConstraints`,
`CheckConstraints`, `StandaloneForeignKeys`, `IndexExpressionKeys`,
`IndexPrefixLengths`, `IndexIncludeColumns`, and `FilteredIndexes`. If input
requests an unsupported feature, rendering returns
`*schema.UnsupportedFeatureError`; SMT never silently drops it.

PostgreSQL supports expression-key, included-column, and filtered indexes.
SQL Server supports included-column and filtered indexes. MySQL supports
expression-key and prefix-length index parts. SQLite supports ordinary/unique
and filtered indexes only. ClickHouse side objects are explicitly unsupported:
its table primary key is a MergeTree sorting key rather than a standalone
relational constraint, and its secondary-index model needs parameters that are
outside this API.

SQLite's named-schema creation is deliberately unsupported when called through
`CreateSchema`. `PlanCreate` follows DMT's established SQLite create behavior:
it treats a configured schema as connection selection and emits unqualified
table DDL. SQLite identities are supported through `CreateTable` only when the
identity is the sole primary-key column, using `INTEGER PRIMARY KEY
AUTOINCREMENT`; a standalone identity `CreateColumn` returns an explicit
unsupported-feature error. SQLite cannot add a standalone foreign-key
constraint through `ALTER TABLE`, so `CreateForeignKey` returns an explicit
unsupported-feature error. ClickHouse supports
the practical create-table subset: it emits `MergeTree` with `ORDER BY` set to
the primary-key columns (or `tuple()` when there is no primary key). ClickHouse
nullability is rendered as `Nullable(T)`, where `T` comes from the canonical
type mapper. The canonical package never represents nullability itself.

ClickHouse `PRIMARY KEY` is a sparse sorting index, not a uniqueness constraint,
so `CreateTable` reports a `primary-key-not-unique` warning whenever a primary
key is supplied. `CreatePrimaryKey` is unsupported for ClickHouse rather than
pretending that table behavior can be added as a relational constraint.

ClickHouse does not allow `Nullable(Array(...))`, `Nullable(Map(...))`, or a
nullable column in its `PRIMARY KEY` / `ORDER BY` expression. The public API
rejects each of those inputs with `*schema.UnsupportedFeatureError`; it never
rewrites an array to `Array(Nullable(...))`, because that changes semantics.

## Warnings and unknown types

`Result.Warnings` returns canonical mapping warnings with table/column context,
plus target-semantics warnings such as the ClickHouse primary-key caveat. The
rendered SQL contains no implicit fallback comments.

The default `UnknownTypeFail` policy rejects unmappable types. Set
`UnknownTypeWarn` or `UnknownTypeTextFallback` to use the dialect's conservative
text fallback; the result then contains an `unknown-type-fallback` warning.

## Custom dialects

Applications can register a `schema.Dialect` implementation into an isolated
registry and select it by its name or aliases:

```go
registry := schema.NewRegistry()
if err := registry.Register(myDialect{}); err != nil {
    return err
}
renderer, err := registry.NewRenderer(schema.Options{TargetDialect: "my-db"})
```

The dialect interface receives only public `schema.Request`, `schema.Table`,
and `schema.Column` values and returns `schema.Result`; it is safe to implement
without importing SMT internals. A custom dialect can additionally implement
`schema.SideObjectDialect` to render indexes and constraints,
`schema.ForeignKeyDialect` to render standalone foreign keys, and
`schema.EvolutionDialect` to render the typed `schema.Evolution` operations
and advertise `EvolutionCapabilities`. These optional extensions are separate
so existing custom dialects remain source compatible. Registries do not share
mutable global state.

## Experimental AI migration facade

`github.com/johndauphine/smt/experimental/migration` is separate from the
stable schema API. Its Go caller supplies the model roles, catalog reader,
artifact store and scratch contracts. The public workflow supports scripted
sessions and can compile typed test actions without a database connection.
The guarded native workflow is experimental. Engine pairs remain unqualified
until native synthetic acceptance passes.

Any future live adapter requires a reviewed scratch-only policy. The adapter
must validate the complete exact candidate bytes for its engine and namespace,
independently attest administrator-designated isolated leases and restricted
principals, verify applicable disclosure consent, confirm cleanup and replay
from fresh scratch. The AI workflow has no production target or apply path.

`ScopedCatalog` enumerates names before requesting table details. The optional
`NativeCatalog` reader takes a caller-owned metadata session with independently
attested visibility. It uses fixed parameterized system-catalog queries for
SQL Server, PostgreSQL and MySQL. Its initial verification surface is plain
numeric tables with supported keys and defaults. Unsupported features and
incomplete exact metadata block planning, including unrecoverable MySQL
auto-increment declarations. This checkpoint has scripted conformance tests.
Server qualification remains an explicit later milestone.

The compiler freezes a name map and paired statement and parameter plans.
Bare JSON numbers are decimal or integer literals. A tagged value such as
`{"bind":"int64","value":"42"}` is an exact native integer parameter.
Generated-row references carry their producing step. Unsupported wire
types refuse instead of being converted. Replay recomputes the paired
programs from the frozen cases and name maps.

The native scratch implementation reparses complete candidate bytes before
opening either restricted session. It validates administrator trust against
actual database and namespace identities, takes a database advisory lease,
builds in an empty namespace, and compares the native read-back with the
source catalog. The observer recompiles frozen test actions and executes
only those statements under separate test privileges. The caller supplies the protected inventory, independent scratch trust,
credential values and a private durable lease journal to `NewNativeScratch`.
Native sessions can be opened only by `Plan` or `Replay` after attestation.
`NewNativeMetadataSource` opens a separately pinned source for catalog-only
reads. `NewHTTPModel` provides stateless OpenAI Responses and LM Studio
clients with per-origin and exact-endpoint consent. None of these Go
constructors loads ambient credentials. See the
[operator guide](experimental-ai-migration.md) for the initial support limits.
