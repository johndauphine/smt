# Experimental AI migration feature matrix

**Matrix version 1.** On 17 December 2026 UTC, both suites passed all nine
directions in isolated labs. Each verdict was reproduced in fresh sessions
without model calls. Both suites used SQL Server 16.0.4250.1 and MySQL 8.0.46.
The numeric suite used PostgreSQL 17.11 and the mixed CRM suite used
PostgreSQL 16.13. Results cover these fixtures and pinned lab settings.

| Source → target | Lab requirement | Generated identity probe | Mixed CRM subset | Numeric suite |
|---|---|---|---|---|
| SQL Server → SQL Server | Native object IDs | Yes | Passed | Passed |
| SQL Server → PostgreSQL | Native object IDs | Yes | Passed | Passed |
| SQL Server → MySQL | MySQL identity view | Unavailable | Passed | Passed |
| PostgreSQL → SQL Server | Native object IDs | Yes | Passed | Passed |
| PostgreSQL → PostgreSQL | Native object IDs | Yes | Passed | Passed |
| PostgreSQL → MySQL | MySQL identity view | Unavailable | Passed | Passed |
| MySQL → SQL Server | MySQL identity view | Unavailable | Passed | Passed |
| MySQL → PostgreSQL | MySQL identity view | Unavailable | Passed | Passed |
| MySQL → MySQL | MySQL identity view | Unavailable | Passed | Passed |

MySQL auto-increment carries seed and session semantics outside the admitted
catalog. The MySQL qualification scenarios use explicit parent IDs. MySQL
requires administrator-owned replacement-proof cleanup evidence. PostgreSQL
and SQL Server currently combine the advisory lease with stable native object
IDs. Their IDs are checked before each drop. Those checks and drop statements
are separate operations, so those labs also require exclusive creation rights
and administrators who honor the lease.

## Mixed order and payment schemas

OpenAI `gpt-6.3-astra` generated both the tests and DDL in separate calls.
Eight directions passed on the first run. An invalid test-generation reply
stopped SQL Server → PostgreSQL before DDL generation. A fresh run passed
with the same checks. Across the nine completed runs, all 182 generated
cases matched source behavior, including 118 rejections. Separate controls
checked stored values, cascading writes and rejection by a named constraint.

The [mixed acceptance suite](live-acceptance.md#mixed-crm-acceptance) uses
four related CRM tables and 22 columns. It combines numeric keys, a unique
account number, a positive quantity check, exact amounts and defaults with
the following portable domains.

| Value | SQL Server | PostgreSQL | MySQL |
|---|---|---|---|
| Unicode text | `nvarchar(max) COLLATE Latin1_General_100_BIN2` | `text COLLATE pg_catalog."C"` | `longtext CHARACTER SET utf8mb4 COLLATE utf8mb4_0900_bin` |
| Binary | `varbinary(max)` | `bytea` | `longblob` |
| Calendar date | `date` | `date` | `date` |
| Local timestamp | `datetime2(p)` | `timestamp(p) without time zone` | `datetime(p)` |

The adapter checks each native declaration and compares the corresponding
storage domain and temporal precision. Precision ranges from zero through
six fractional digits. Use dates in years 1000 through 9999 for the shared
range. The fixture exercises leap day, six fractional digits, Unicode,
arbitrary binary bytes, nulls and composite key cascades. All parent IDs
are explicit. Large text and binary columns must stay out of cross-engine
keys and indexes. Native catalog inspection blocks masked and FILESTREAM
columns on SQL Server and invisible columns on MySQL. These features cannot
be reproduced by the plain scratch declarations.

Values are bound and limited to 4,096 bytes per encoded
value, including hexadecimal digits for binary data. A pass covers the
tested values and operations. It says nothing about maximum native capacities
or general collation equivalence.

## Additional PostgreSQL coverage

PostgreSQL self-pairs also have hermetic tests for the following domains.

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
expressions and cross-engine bounded character and time-of-day columns
remain unavailable.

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
