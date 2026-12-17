# Experimental AI migration feature matrix

**Matrix version 1.** This records what the adapters admit and what the
hermetic suite exercises. On 17 December 2026 UTC, the native numeric
suite and model-free replay passed all nine ordered directions in isolated
synthetic labs. Versions tested were SQL Server 16.0.4250.1, PostgreSQL 17.11,
and MySQL 8.0.46. The native record covers the matrix fixtures and pinned lab
settings. The PostgreSQL mixed-type extension has hermetic evidence.

| Source → target | Numeric schemas | Generated identity probe | Mixed typed schemas | Native outcome |
|---|---|---|---|---|
| SQL Server → SQL Server | Admitted | Yes | Unavailable | Passed numeric suite |
| SQL Server → PostgreSQL | Admitted | Yes | Unavailable | Passed numeric suite |
| SQL Server → MySQL | Requires identity-view attestation | Unavailable | Unavailable | Passed numeric suite |
| PostgreSQL → SQL Server | Admitted | Yes | Unavailable | Passed numeric suite |
| PostgreSQL → PostgreSQL | Admitted | Yes | Admitted within the types below | Passed numeric suite |
| PostgreSQL → MySQL | Requires identity-view attestation | Unavailable | Unavailable | Passed numeric suite |
| MySQL → SQL Server | Requires identity-view attestation | Unavailable | Unavailable | Passed numeric suite |
| MySQL → PostgreSQL | Requires identity-view attestation | Unavailable | Unavailable | Passed numeric suite |
| MySQL → MySQL | Requires identity-view attestation | Unavailable | Unavailable | Passed numeric suite |

MySQL auto-increment carries seed and session semantics outside the admitted
catalog. The MySQL qualification scenarios use explicit parent IDs. MySQL
requires administrator-owned replacement-proof cleanup evidence. PostgreSQL
and SQL Server currently combine the advisory lease with stable native object
IDs. Their IDs are checked before each drop. Those checks and drop statements
are separate operations, so those labs also require exclusive creation rights
and administrators who honor the lease.

## PostgreSQL mixed types

| Domain | Test value | Catalog and observation scope |
|---|---|---|
| Exact numeric | JSON number or `{"bind":"int64","value":"41"}` | Existing integers and bounded decimal precision and scale |
| Text | `{"bind":"text","value":"café 路線"}` | UTF-8 `text` and `varchar` with explicit `pg_catalog."C"` collation. Bytes are preserved through encoding without Unicode normalization |
| Binary | `{"bind":"bytes","value":"007fff"}` | `bytea` with lowercase hexadecimal evidence |
| Date | `{"bind":"date","value":"2024-02-29"}` | ISO calendar dates in years 0001–9999 |
| Time of day | `{"bind":"time","value":"14:05:09.001234"}` | `time` without time zone with zero to six fractional digits |
| Local timestamp | `{"bind":"local_timestamp","value":"2024-02-29T14:05:09.001234"}` | `timestamp` without time zone with zero to six fractional digits |

New domains use bound values. Typed row evidence preserves nulls, exact values,
Unicode sequences, fractional precision and unordered row multiplicity.
Mixed composite dependencies are allowed within the local acyclic scope and
require compatible bound reference domains. Typed defaults, fixed-width text,
other collations, time zones, out-of-range calendar values, procedural
expressions and cross-engine mixed typed layouts remain unavailable.

## Local row expression policy

The ordinary DDL parser accepts the plain table and index subset. The Go
function `InspectInvokerProjection` recognizes a single review-only
PostgreSQL 14+ SQL function declaration that returns its own typed argument.
It requires `IMMUTABLE SECURITY INVOKER` and refuses function calls, SQL
queries, additional statements and trigger definitions. `EngineRoutineCapability`
reports that static capability separately. The `local_row_expression` request
policy currently fails before rehearsal. Function and trigger execution need
independent privilege, read-back and cleanup proofs.

See the [scratch qualification contract](live-acceptance.md#experimental-ai-scratch-acceptance)
for lab prerequisites.
