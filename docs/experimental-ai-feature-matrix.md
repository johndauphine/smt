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

The original MySQL qualification scenarios used explicit parent IDs.
See [hybrid column support](#hybrid-column-support) for the newer
auto-increment scope. MySQL
requires administrator-owned replacement-proof cleanup evidence. PostgreSQL
and SQL Server currently combine the advisory lease with stable native object
IDs. Their IDs are checked before each drop. Those checks and drop statements
are separate operations, so those labs also require exclusive creation rights
and administrators who honor the lease.

## Deterministic renderer verification

`smt create --generation deterministic --verify` rehearses SMT's own DDL
in scratch. Program rendering is covered by hermetic tests for all nine
engine pairs. Scratch execution and replay are covered against the
in-package scratch fixture for SQL Server, PostgreSQL and MySQL targets,
and through the public `NativeScratch` type the CLI constructs for SQL
Server to PostgreSQL. These are not end-to-end CLI runs, and the feature
has not been qualified against live labs yet, so treat its results as
diagnostics. Collation and identity seed and mode are known renderer gaps
([#271](https://github.com/johndauphine/smt/issues/271),
[#270](https://github.com/johndauphine/smt/issues/270)) and are reported
as differences.

## Hybrid admission on untuned schemas

On 19 December 2026 UTC, `smt create --generation hybrid` ran once in each
of 18 directions: SMT's CRM fixture from each engine, Pagila from
PostgreSQL, Sakila from MySQL and Northwind from SQL Server, each to all
three targets. The schemas were loaded unchanged. The labs came from the
[loopback lab kit](../labs/loopback/README.md) and used PostgreSQL 16.13,
MySQL 8.4.13 and SQL Server 16.0.4250.1.

**Admission rate: 0 of 18.** Every run stopped at preflight with
`catalog_outside_hybrid_scope`, before any model call. No renderer gaps
were found, verified or left unverified, and no translator calls were
made. The verdict does not depend on the target or the model.

| Source schema | Catalog gaps | Outside compiler type or collation scope | Non-numeric defaults | Other |
|---|---|---|---|---|
| CRM, PostgreSQL | 156 | 107 | 46 | 3 computed expressions |
| CRM, MySQL | 162 | 94 | 29 | 20 column features, 13 identity, 6 other |
| CRM, SQL Server | 143 | 113 | 28 | 2 computed expressions |
| Pagila | 314 | 99 | 86 | 56 non-plain tables, 56 inheritance, 15 triggers, 2 other |
| Sakila | 89 | 43 | 16 | 15 column features, 13 identity, 2 index features |
| Northwind | 84 | 68 | 0 | 16 constraint or index state |

The compiler's typed scope admits numerics, a few binary-collated text
and LOB types, `date`, local timestamps and `time`. Bounded `varchar`
with a default collation, `timestamptz`, `uuid` and most defaults fall
outside it, and those appear in almost every real table. Widening that
scope is the next step. Re-measure admission after it.

**After increment A (collation-neutral text).** Character columns under
allowlisted collations are now typed as neutral text (see
[collation-neutral text](#collation-neutral-text)). Admission is still 0
of 18: the defaults that increment B addresses stop every source.

| Source schema | Type or collation gaps before | After increment A |
|---|---|---|
| CRM, PostgreSQL | 107 | 56 |
| CRM, MySQL | 94 | 45 |
| CRM, SQL Server | 113 | 60 |
| Pagila | 99 | 78 |
| Sakila | 43 | 21 |
| Northwind | 68 | 23 |

The remaining type gaps are mostly `timestamptz` (increment C), booleans,
fixed-width `char`, JSON, arrays and legacy SQL Server types such as
`ntext`, `money` and `datetime`. Every lab collation is on the neutral
allowlist. Twelve CRM checks report `text_predicate_outside_neutral_scope`:
eleven apply `UPPER`, `LOWER` or a pattern match to neutral text (five on
PostgreSQL, three each on MySQL and SQL Server), and MySQL reads one back
in a form the expression parser does not recognize.

**After increment B (typed defaults).** Literal and clock defaults on
typed columns are now rendered by SMT (see [typed
defaults](#typed-defaults)). Admission is still 0 of 18: every remaining
default finding sits on a column outside the typed scope (`timestamptz`,
booleans, UUIDs, JSON, `char`), and MySQL `ON UPDATE` clauses remain
column-feature gaps.

Both columns count every catalog gap, of any reason; the earlier table
counted type and collation gaps only.

| Source schema | All catalog gaps after increment A | After increment B |
|---|---|---|
| CRM, PostgreSQL | 113 | 107 |
| CRM, MySQL | 117 | 96 |
| CRM, SQL Server | 96 | 90 |
| Pagila | 293 | 291 |
| Sakila | 67 | 67 |
| Northwind | 39 | 39 |

**After booleans.** Boolean columns joined the typed scope (see
[booleans](#booleans)). Admission is still 0 of 18. All catalog gaps:

| Source schema | After increment B | After booleans |
|---|---|---|
| CRM, PostgreSQL | 107 | 85 |
| CRM, MySQL | 96 | 96 |
| CRM, SQL Server | 90 | 79 |
| Pagila | 291 | 287 |
| Sakila | 67 | 67 |
| Northwind | 39 | 38 |

MySQL sources do not move, because their `tinyint(1)` columns were
already in the numeric scope.

**After increment C (offset timestamps).** Offset timestamp columns
joined the typed scope (see [offset timestamps](#offset-timestamps)).
Admission is still 0 of 18. All catalog gaps:

| Source schema | After booleans | After increment C |
|---|---|---|
| CRM, PostgreSQL | 85 | 60 |
| CRM, MySQL | 96 | 96 |
| CRM, SQL Server | 79 | 78 |
| Pagila | 287 | 215 |
| Sakila | 67 | 67 |
| Northwind | 38 | 38 |

The largest remaining reasons after increment C:

- **Pagila:** it uses inheritance, partitioned (non-plain) tables and
  triggers. M4 leaves all three out, so Pagila cannot be admitted in M4.
- **Northwind:** 16 of its 38 gaps are disabled or untrusted
  constraints.
- **The other schemas:**
  - types still outside the scope: UUIDs, JSON, arrays, `char`, MySQL
    `enum`/`set`;
  - non-numeric defaults on columns that are not typed;
  - typed defaults outside the literal and clock classes (on PostgreSQL,
    the clock defaults on `timestamptz` columns);
  - incomplete MySQL `AUTO_INCREMENT` identity definitions;
  - column features (MySQL `ON UPDATE`, invisible columns).

Bringing the labs up surfaced one product fix. SQL Server 2022 reports
`VIEW SECURITY DEFINITION` and `VIEW PERFORMANCE DEFINITION` as implied
by database-level `VIEW DEFINITION`. The metadata read-only check now
accepts them. The kit now grants schema-scoped `VIEW DEFINITION`, as the
operator guide documents, so a unit test pins the fix.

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

## Ordinary CLI survey schema

On 18 December 2026 UTC the built `smt create` executable ran unattended on
a new [ocean survey schema](live-acceptance.md#ordinary-cli-survey-acceptance).
SMT read live catalog metadata from three isolated source servers. It used
OpenAI `gpt-6.3-astra` in separate calls for tests and translation, with
independent source and target labs for each pair. No operator chose a
candidate or retried a direction. All nine first test proposals and first
translations passed. No model correction was needed in this run.

| Source and target | PostgreSQL 16.13 | MySQL 8.0.46 | SQL Server 16.0.4250.1 |
| --- | --- | --- | --- |
| PostgreSQL 16.13 | First attempt | First attempt | First attempt |
| MySQL 8.0.46 | First attempt | First attempt | First attempt |
| SQL Server 16.0.4250.1 | First attempt | First attempt | First attempt |

Each of the nine connected cases exercised all 15 tables. All 540 actions
matched. These included 135 required-column rejections with identical
logical reasons and unchanged state. The catalog checks covered 179 columns,
24 foreign keys, 24 secondary indexes, 15 primary keys, 10 unique constraints
and 13 checks per direction. Each exported script matched the selected
candidate bytes. All nine separate digest-authenticated replays passed
without model calls.

Separate eight-table CLI tests used scripted model responses against real
databases. Two early live-source passes stopped for all three SQL Server
source pairs. The first exposed an overly broad metadata grant. The next
exposed differing arithmetic session settings. Restricting the grant to
the synthetic schema and aligning the metadata session with scratch fixed
both. The subsequent full matrix passed. For file input, a fresh scripted
matrix forced a bad key reference, a refused statement and a changed numeric
default in each direction. All nine recovered within the configured budgets
and replayed. The file grammar also has offline checks for all three survey
scripts.

These tests qualify the portable declarations above, including numeric
defaults, composite keys, acyclic relationships, descending index columns
and the tested write scope. SMT maps primary keys to MySQL's table-local
`PRIMARY` name and derives a table-specific name in the other direction.
Catalog equivalence and the tested writes do not establish identical
collations, capacities, behavior under concurrent writes, or coverage of
every constraint violation. The survey uses explicit IDs. The wider CRM
types and dialect features below remain specific to that separate gate.

## Full CRM fixture

**Release baseline.** The v1.5.0 rerun using Astra for both roles had
seven first-attempt passes. MySQL and PostgreSQL to SQL Server required
outside guidance. The final 540 matching actions demonstrate the behavior
of those selected scripts. Only seven directions succeeded unaided.
Use the [unattended matrix](live-acceptance.md#full-15-table-crm-acceptance)
for a new autonomous verdict.

### Unattended qualification

On 18 December 2026 UTC two independent runs used OpenAI
`gpt-6.3-astra` for both roles. Each started with fresh databases.
SMT accepted all nine first test proposals and froze the suites before
translation. SMT supplied all feedback and selected the scripts.

| Run | First attempt | Automatic recovery | Failed | DDL calls |
| --- | ---: | ---: | ---: | ---: |
| Initial implementation | 8 | 1 | 0 | 11 |
| After review fixes | 8 | 1 | 0 | 12 |

PostgreSQL to SQL Server needed corrections in both runs. The grammar
rejected the first two scripts each time. The third script passed in the
initial run. In the second run, SMT detected a text type or width mismatch
on `type_smoke.s_inline_max` in the third script. The fourth passed.

Each run matched 540 actions across the nine directions, including 135
required-column rejections. All 36 source and target observations per run
were stable on repeat. The labs used PostgreSQL 16.13, SQL Server 16.0.4250.1
and MySQL 8.0.46. These results apply to the pinned fixtures and the scope
below. They do not predict success rates for other schemas or runs.

Those runs predate the [email checks](live-acceptance.md#full-15-table-crm-acceptance).
A SQL Server translation accepted tabs and line feeds that the PostgreSQL
fixture rejects. The current gate requires 24 additional rejected updates
for each PostgreSQL source direction and checks the resulting state. This
covers the tested inputs only. It does not prove that two predicates agree
on every address.

### Historical assisted qualification

On 17 December 2026 UTC the [full fixture gate](live-acceptance.md#full-15-table-crm-acceptance)
exercised the 15 native tables in each of the nine directions on PostgreSQL
16.13, SQL Server 16.0.4250.1 and MySQL 8.0.46. The native fixtures have
172, 176 and 177 columns respectively. This is a separate integration test
for these pinned files. It does not expand the ordinary planner, CLI,
qualification matrix or deployment capabilities.

OpenAI `gpt-6.3-astra` authored one connected suite per direction before
DDL generation. Five translations needed complete replacements after
catalog review. The fixes restored SQL Server clock defaults, preserved
the scale of computed order totals, carried MySQL secondary indexes to
PostgreSQL and kept PostgreSQL instants distinct from local MySQL datetimes.
No generated tests changed during correction.

Each final script matched 60 direct actions on fresh source and target
copies, twice. Each table received an insert, a changed update, a rejected
update of a required column and a delete. All 135 rejections matched the
source reason and resulting data. The catalog checks compare key bindings
and actions, ordered columns, integer and floating-point domains, declared
widths, decimal precision and temporal domains. They also check the
fixture's literal defaults, clock and UUID generators, generated-column
presence and the columns referenced by each named check. The same-engine
controls also compare native column facts and constraint definitions.

The result covers one connected row per table and the observed values.
Cross-engine check predicates, collations, identity permissions and domain
limits still require individual review.

- PostgreSQL and MySQL retain at most six of SQL Server's seven fractional
  time digits. The scenarios use UTC instants in the shared date range.
  MySQL `TIMESTAMP` and SQL Server `datetimeoffset` have different ranges
  and offset behavior.
- Moving from MySQL leaves five `ON UPDATE` clocks without automatic
  updates on PostgreSQL and SQL Server. The cases supply timestamps
  explicitly. Both targets store the generated product margin. PostgreSQL
  also limits the unsigned `payments.id` to a signed identity range.
- SQL Server infers a non-null result for PostgreSQL's generated
  `employees.full_name` because both input names are required.
- Arrays, JSON, UUIDs, enumerations and sets are compared using the values
  actually stored. The cases do not exhaustively test native syntax, field
  capacities, default clock execution or rejection of invalid domain members.

## Collation-neutral text

A character column under an allowlisted collation is typed as neutral
text: PostgreSQL `varchar(n)` and `text`, SQL Server `varchar(n)`,
`nvarchar(n)` and their `max` forms, and MySQL `varchar(n)` and the
`text` tiers (`tinytext` counts as 255 characters). Bounded lengths run
from 1 through 4000 characters. Fixed-width `char` and `nchar`, `ntext`
and enumerated types stay outside the scope.

The allowlist holds collations whose equality on the neutral alphabet is
plain character identity:

- PostgreSQL: any deterministic collation, which compares equal only for
  equal bytes. Nondeterministic collations stay outside the scope. The
  catalog query needs PostgreSQL 12 or later.
- SQL Server: the `Latin1_General_` family and the `SQL_Latin1_General_CP1_`
  collations, all code page 1252 for `varchar`.
- MySQL: the `utf8mb4` root, Unicode, general and binary collations, their
  `utf8mb3` counterparts (spelled `utf8_` on MySQL 5.7), and the `latin1`
  and `ascii` general, Swedish and binary collations.

Language tailorings stay out because they can merge sequences of plain
letters: under a Hungarian collation, `ccs` equals `cscs`.

Test values for neutral columns use only lowercase ASCII letters and
digits, at most the declared length. The test author sees such columns
with collation `neutral`. Under that alphabet, the allowlisted collations
agree on equality, uniqueness and foreign-key matching. They need not
agree on order. One character is also one byte, one UTF-16 unit and one
code point on every engine. The source scratch rebuild normally uses a
binary collation for neutral fields. Hybrid PostgreSQL preserves the
database default for declarations wider than the binary adapter's
4,096-character limit. A reference into
a neutral column must come from a neutral column no longer than it.

Because test values are neutral, the scratch comparison cannot see a
narrower character set or a smaller text tier. So a whole-script
candidate must declare a neutral column at least as wide as its source.
Character sets rank ASCII, then single-byte (`latin1`, code page 1252),
then MySQL `utf8mb3`, then full Unicode (PostgreSQL UTF8, MySQL `utf8mb4`
and SQL Server `NVARCHAR`), and the candidate's rank must be at least the
source's. A bounded length counted in bytes (SQL Server UTF-8 `VARCHAR(n)`
and MySQL `TINYTEXT`) is accepted only for an ASCII source or one that
also counts bytes: a `latin1` or code page 1252 character can take two
bytes in UTF-8. An unbounded column keeps a capacity tier no
smaller than the source's: MySQL `TEXT` and `MEDIUMTEXT` hold less than
`LONGTEXT`, SQL Server `MAX` and PostgreSQL `text`.

Across engines, neutral columns may form keys when every key column is
bounded and the key fits SQL Server's 900-byte limit. Count two bytes per
character and the declared width of bounded binary fields. MySQL indexes,
including foreign key indexes, must fit 3,072 bytes at four bytes per
character. The shared projection counts UUIDs as 16 bytes on SQL Server
and 36 characters on MySQL. Reserve 17 bytes for other key columns.
MySQL has a conservative 60,000-byte budget for bounded neutral columns
including length prefixes. The shared projection also counts the remaining
columns toward that budget. Same-engine pairs keep their source limits.

For a column that remains neutral, a CHECK or filtered-index predicate
stays in scope only when it uses `=`, `<>`, `IN` and `IS [NOT] NULL` between
neutral columns, neutral string literals and `NULL`, combined with `AND`,
`OR` and `NOT`. Ordering comparisons, `LIKE`, functions such as `UPPER`
and numeric or hexadecimal literals keep the table outside the scope, as
do PostgreSQL casts to any type other than `text` or `varchar` and any
predicate the expression parser does not recognize.

### Checked text in hybrid mode

Only a recognized source CHECK can give a column a wider test alphabet.
Filtered indexes and unrelated columns keep the neutral rules above.
The hybrid renderer requires a matching engine and a supported source
collation for these checks. It compares the stored check and collation
again after building each scratch copy. For the PostgreSQL database
default, the checked domain requires matching locale settings for
sorting and character classification. Case-insensitive equality can
accept mixed case even where the CHECK compares a value with its uppercase
form. The source database determines the verdict.

| Model marker | Source rule | Test domain |
|---|---|---|
| `checked_upper`, `checked_lower` | A column equals its own `UPPER` or `LOWER` value | ASCII letters, digits, hyphen and underscore |
| `checked_color` | Six hexadecimal digits following `#`, optionally guarded by a null check on the same column | ASCII letters, digits and `#` with exact width for fixed codes |
| `checked_email` | PostgreSQL's anchored address pattern excluding whitespace and additional at signs | ASCII letters, digits, `@._+-`, spaces and tabs for negative probes |

The PostgreSQL address pattern uses a POSIX whitespace class and a
literal dot in brackets in executable SQL. SQL Server's bracketed LIKE
pattern is specific to color codes. Other regular expressions stay
outside this adapter. MySQL's catalog escaping is decoded only for
simple introduced labels and the fixed color pattern. Renaming a column
to `email` has no effect.

## Typed defaults

Hybrid and deterministic runs render two kinds of default on a typed
column themselves, through the expression IR:

- A literal in the column's domain: neutral-alphabet text, an ISO date,
  a time or a local timestamp within the column's fractional precision.
  Its value is compared exactly.
- A clock: the current local or UTC timestamp on a local timestamp
  column, the current local date on a date column, the current local
  time on a time column. Scratch snapshots read such a column as a
  constant when it holds a value and as NULL otherwise, so only presence
  is compared, for supplied values too. The test author is told so.
  Clock columns are therefore value-unverified: their declared type and
  fractional precision are compared through the catalog, but no stored
  value is. Only the class is compared, not the zone: SQL Server's local
  clock reads the server's zone, while PostgreSQL and MySQL read the
  session's, and no run compares them, so `clock:now` on both sides
  means the same kind of default, not the same instant. The UTC date or
  time (for example `CONVERT(date, GETUTCDATE())`) stays a gap, because
  its class could not be told apart from the local one.

The scratch read-back compares an engine-neutral class of each typed
default (`text:pending`, `clock:utc`). Any other typed default, including
an expression outside the IR, stays the catalog gap
`typed_default_or_identity_requires_adapter`. Whole-script runs report
each typed default as `typed_default_requires_hybrid`, because the
candidate grammar has no typed `DEFAULT` clause.

MySQL reports a literal default unquoted and an expression default with
`DEFAULT_GENERATED`. SMT's catalog query now quotes literal defaults on
non-numeric columns, so all three engines report them alike, and no
longer treats `DEFAULT_GENERATED` alone as a column-feature gap.
`ON UPDATE` and invisible columns still are.

## Booleans

PostgreSQL `boolean`, SQL Server `bit` and MySQL's signed `tinyint(1)`
form one value kind, bound as `{"bind":"boolean","value":"true"}` or
`"false"` and compared by value. An unsigned `tinyint(1)` stays numeric.
Scratch snapshots read a boolean as the text `true` or `false`; any
other integer a MySQL `tinyint(1)` holds reads as itself and fails the
comparison. A literal default is admitted as `boolean:true` or
`boolean:false`: `true`/`false` on PostgreSQL and `1`/`0` on SQL Server
and MySQL. A candidate declares a boolean column as `BOOLEAN`, `BIT` or
`TINYINT(1)` (MySQL `BOOLEAN` is the same type).

This verification assumes a MySQL `tinyint(1)` holds only 0 and 1, as
`smt create`'s boolean mapping does. Scratch runs use test values only,
so source rows holding 2 to 127 are never seen, and a PostgreSQL
`boolean` or SQL Server `bit` target could not store them. A reference
between `tinyint(1)` and a wider integer is now refused, though MySQL
allows it.

## Reduced schemas

The owner chose to run the live model batches (milestone 5) on reduced
copies of the lab fixtures. `smtlab.py reduce` (see the lab kit's README)
removes what SMT refuses until each copy's same-engine direction reaches
the test author. Each change is logged with SMT's reason, and everything
removed counts as **unverified** for that schema.

| Reduced copy | Rounds | Changes |
|---|---|---|
| CRM, PostgreSQL | 27 | 26 columns, 27 checks or indexes, 18 defaults |
| CRM, MySQL | 2 | 48 columns, 4 checks or indexes, 13 identities |
| CRM, SQL Server | 6 | 54 columns, 3 checks or indexes |
| Pagila | 2 | 56 tables (`payment` and its partitions), 15 triggers, 26 defaults, 4 columns, 1 index |
| Sakila | 5 | 21 columns, 13 identities, 2 indexes renamed, 2 dropped, 1 foreign key on a cycle |
| Northwind | 2 | 22 columns (2 tables lost their last column and were dropped); 16 constraints re-enabled `WITH CHECK` |

With every model role closed, **10 of the 18 directions reach the test
author**:

- CRM: PostgreSQL→PostgreSQL, SQL Server→PostgreSQL, SQL Server→SQL
  Server, and MySQL to all three.
- Pagila: PostgreSQL→PostgreSQL.
- Sakila: MySQL→MySQL and MySQL→SQL Server.
- Northwind: SQL Server→SQL Server.

The other 8 stop on direction-specific limits:

- **Offset timestamps on a MySQL target** (refused by design):
  - CRM SQL Server→MySQL;
  - CRM PostgreSQL→MySQL;
  - Pagila→MySQL.
- **PostgreSQL `time` is not portable:** CRM PostgreSQL→SQL Server.
- **An index on unbounded neutral text:** Pagila→SQL Server.
- **Hybrid renderer naming limits:**
  - Sakila→PostgreSQL and Northwind→PostgreSQL. Their index names repeat
    across tables, but PostgreSQL index names are unique per schema.
  - Northwind→MySQL: the MySQL identity name pattern refuses a table.

Findings from building the copies:

- **Model description refusals:** catalogs with neutral columns or
  neutral and boolean checks were refused as unsafe for model
  disclosure. This is fixed.
- **Checks outside the fragment grammar:** 27 CRM PostgreSQL checks pass
  catalog admission but sit outside the hybrid fragment grammar.
- **SQL Server `tinyint`:** it passes admission but the hybrid renderer
  refuses it.
- **MySQL key names:** a MySQL foreign key and its same-named supporting
  index collide in the hybrid renderer's single name space.
- **MySQL `AUTO_INCREMENT`:** it always reads as an incomplete identity,
  because the catalog does not report its seed and increment.

## Live batch 1 (milestone 5)

These runs use the reduced copies, hybrid generation and three runs per
direction. The Anthropic model is Claude Opus 5.5. The local model is
gemma 4 26B in LM Studio, with a 64K context window.

| Direction | Claude: verified on first attempt / recovered / failed | Build |
|---|---|---|
| Pagila PostgreSQL→PostgreSQL | 3 / 0 / 0 | c05e686 |
| CRM SQL Server→SQL Server | 3 / 0 / 0 | 4d3e370 |
| CRM SQL Server→PostgreSQL | 2 / 0 / 1 (the source rejected the test author's setup) | 4d3e370 |
| Other 7 directions | not yet rerun on 4d3e370 | |

- **Gemma failed all 30 runs** on the first build. SMT rejected its test
  sets in 28 of them (one insert or one uniqueness case per table, a
  repeated column, a value paired with the wrong column), and the test
  author timed out at 180 seconds in the other 2.
- **No run has needed an automatic recovery yet.** The translator made one
  call in each CRM run with a MySQL source, for its single gap.

The earlier Claude runs stopped on SMT faults, not model faults. Each fix
below was reviewed:

- the source scratch copy could not build checks described through the
  expression IR (c91c80f, then 77e5d1f and b7294f0);
- a unique constraint rendered as a unique index failed both the
  comparison and rejection attribution (dfe32b0, 2d3a8a2; owner
  decision);
- one check read through two grammars compared as different (2d3a8a2);
- the identity mode was compared between SQL Server and PostgreSQL
  (4d3e370; owner decision);
- an Anthropic credit-balance error and an LM Studio context overflow
  were both reported as `*_policy` stops.

Known limits that fail closed:

- **Explicit-id inserts.** Across SQL Server and PostgreSQL these are left
  to behaviour cases. A hybrid candidate cannot repair the skeleton's
  `BY DEFAULT`. From PostgreSQL `BY DEFAULT` to SQL Server, no candidate
  can match.
- **Equivalent checks that still compare as different:**
  - a bare Boolean column against `= 1`;
  - Boolean term checks across engines;
  - `a + b` against `b + a`.
- **Clustered unique constraints** still compare as different.
- **PostgreSQL `NULLS NOT DISTINCT`** is not read.
- **Arithmetic and case functions:**
  - integer arithmetic can overflow on one engine and not another;
  - UPPER and LOWER on non-ASCII text are compared on their structure,
    not on what they return.

## Live batches 2–6 (milestone 5)

Owner decisions made during these batches:

- **Model roles.** The goal is to test SMT, not the models. So one strong
  cloud model fills both roles (translator and test author): Claude Opus
  5.5, then OpenAI gpt-6.3-astra. The owner dropped the requirement for a
  local model after three local models failed (below).
- **Widening.** Across engines, a target integer or text type that holds
  every source value matches (for example `INT UNSIGNED`→`bigint`,
  `TINYTEXT`→`text`). Signed MySQL `tinyint` renders as `SMALLINT` on SQL
  Server, whose `tinyint` is unsigned.
- **MySQL→MySQL was deferred in phase 5.** The scratch builder role
  holds no ALTER privilege, and adding a foreign key or check with
  `ALTER TABLE` needs it. The INDEX grant was added (owner approval), so
  `CREATE INDEX` now builds.
- **SQL Server multiple cascade paths are refused** with the foreign keys
  named, before any DDL runs (owner choice: "refuse with clear error").

All runs use the [reduced copies](#reduced-schemas), not a fresh full
CRM run. The two models' results come from different builds: the Claude
batches (2–4) ran before the fixes below and were not rerun, by owner
decision; the OpenAI batch ran on the fixed build. They are not a
same-build comparison.

### OpenAI gpt-6.3-astra, both roles (phase 5 build)

Three runs per direction, on 4 of the 10 reduced directions that reach
the test author.

| Direction | Verified first attempt / recovered / failed | Gaps found / verified / unverified | Translator calls per run |
|---|---|---|---|
| Northwind SQL Server→SQL Server | 3 / 0 / 0, plus 1 probe verified | 0 / 0 / 0 | 0 |
| CRM MySQL→SQL Server | 3 / 0 / 0 | 1 / 1 / 0 | 1 |
| CRM MySQL→PostgreSQL | 3 / 0 / 0 | 1 / 1 / 0 | 1 |
| Sakila MySQL→SQL Server | 0 / 0 / 3 | 0 / 0 / 0 | 0 |

- No run needed an automatic recovery, and SMT rejected none of the model's
  test sets.
- Sakila→SQL Server failed to build: `film` references `language` twice,
  both `ON UPDATE CASCADE`, and SQL Server refuses multiple cascade paths
  (error 1750). SMT now refuses this schema up front, naming both keys.
  It stays unverified until the source changes one key to `NO ACTION`.

### Claude Opus 5.5, both roles

| Batch | Direction | Result | Cause |
|---|---|---|---|
| 2 | Pagila PostgreSQL→PostgreSQL | 3 / 0 / 0 verified | |
| 2 | CRM PostgreSQL→PostgreSQL | 0 / 0 / 3 | SMT rejected 2 test sets (more than one insert per table); the source rejected the third's setup |
| 2 | Northwind SQL Server→SQL Server | 0 / 0 / 3 | Clustered key storage differed (SMT fault, fixed in af9ff88 and d8e4370); one test set rejected |
| 2 | Sakila MySQL→SQL Server, MySQL→MySQL | 0 / 0 / 6 | `RESTRICT` on SQL Server, unsigned widening, the missing INDEX grant (SMT faults, fixed) |
| 3 | CRM MySQL→SQL Server, →PostgreSQL, →MySQL | 0 / 0 / 9 | Widening of unsigned integers and `TINYTEXT` (fixed in d5c5049); MySQL→MySQL hit the ALTER limit |
| 4 | 9 runs | not scored | Anthropic credits ran out (reported as `test_author_policy`); Northwind stopped on a render prefix check, fixed in d8e4370 |

Each CRM run with a MySQL source found its one gap, and the translator
answered in one call. The failures were SMT faults or a billing stop, not
translation errors. The MySQL `ALTER` limitation remained open through
the end of phase 5.

### Local models (LM Studio)

| Model | Runs | Result |
|---|---|---|
| gemma 4 26B | 12 (batch 5) | 0 verified: SMT rejected 11 test sets (`expected_one_insert_per_table`, `duplicate_column`); 1 timed out at 180 s |
| gemma 4 31B | 1 probe | Test set rejected (`invalid_action_or_scope`) after about 8 minutes |
| Muse Glimmer 1.5 | 1 probe | Test set rejected (`expected_one_insert_per_table`) after about 5 minutes |

Local endpoints may now wait up to 30 minutes per request (cloud endpoints
stay at 3), so a slow local model is no longer cut off. The local models
finished but wrote test sets that break SMT's insert-only contract.

## Full CRM hybrid admission

### 20 December 2026 · connected writes

The compiled `smt create --generation hybrid` verified all nine directions
on the first attempt. Zero needed automatic recovery and zero failed. Each
direction ran once with a full 15-table native CRM source, dedicated
metadata and scratch servers, and OpenAI `gpt-6.3-astra` configured for
both roles. SMT handled every proposal, candidate selection and replay.
No tests or candidates were edited, excluded, discarded or resubmitted.

The [lab sweep](../labs/loopback/README.md#full-crm-admission) used
`--full-crm --all-writes --max-test-repairs 2`, one repeat and a budget of
three candidate attempts. Each cell counts matched steps in one connected
scenario. The last two columns count additional independent cases for
**each** target.

| Source | SQL Server | MySQL | PostgreSQL | Check rejections | Email controls |
|---|---:|---:|---:|---:|---:|
| SQL Server | 60/60 | 60/60 | 60/60 | 8/8 | 0 |
| MySQL | 60/60 | 60/60 | 60/60 | 2/2 | 0 |
| PostgreSQL | 60/60 | 60/60 | 60/60 | 8/8 | 6/6 |

Across the connected scenarios, 135 inserts, 135 direct updates and 135
child-first deletes succeeded. The 135 required-column null probes were
rejected on the intended column with no changes to any observed table.
Every scenario finished with all tables empty. The 54 independent check
rejections and 18 email controls also matched in reason and resulting state.

The test author made nine proposals. Only the three MySQL sources needed
translation calls, one apiece for `order_items.chk_oi_disc`. SMT verified
each fragment. Fresh model-free replays matched all nine selected programs,
source observations and verdicts. Offline reporting authenticated every
bundle against its original digest. No lease remained after the sweep.

A subsequent review tightened signed range checks, JSON Unicode validation
and selector preflight. The revised CLI authenticated all nine original
bundles and reproduced the selected SQL and observations in nine fresh
scratch replays with zero model calls. It rejected all 81 in-memory
variations with missing or inconsistent evidence.

The six cross-engine directions use the [shared write domain](#shared-write-domain).
Both MySQL cross-engine suites explicitly changed five automatic timestamp
columns each. Automatic refresh, unexercised cascades and collation behaviour
outside the frozen values remain unverified. The separate fixture benchmark
remains available for additional coverage.

### 20 December 2026 · shared insert qualification

All nine directions passed on the first attempt. There were zero automatic
recoveries, failures or excluded cases. One fresh unattended run per pair
used the compiled `smt create --generation hybrid`, the full 15-table live
source catalog, isolated scratch databases and OpenAI `gpt-6.3-astra` in
both roles. The same budget of two test repairs and three candidate
attempts applied to every pair. No operator selected a candidate, changed
a test or retried a direction.

| Source → target | SQL Server | MySQL | PostgreSQL | Extra controls per direction |
|---|---:|---:|---:|---:|
| SQL Server | 9/9 | 9/9 | 9/9 | 0 |
| MySQL | 3/3 | 3/3 | 3/3 | 0 |
| PostgreSQL | 9/9 | 9/9 | 9/9 | 6/6 |

The cells count matched model cases. Each direction included one connected
scenario with successful inserts on all 15 tables. The other 54 cases
matched rejections, including the reason and resulting data. All 18
additional email controls also matched. Nine test-author calls generated
the suites. Only the MySQL sources needed translator calls, one each for
`order_items.chk_oi_disc`. SMT verified all three fragments.

Each selected program reproduced its catalog, writes and verdict on
fresh scratch databases with no model calls. Offline checks authenticated
each bundle against its original run digest. A subsequent CLI fix routes
renderer warnings to standard error during `ai report --json`. The fixed
reader reproduced all nine reports from the same evidence.

The [shared insert domain](#shared-insert-domain) applies to all six
cross-engine directions in this earlier batch. It covered inserts only.
The connected write batch above measures the expanded scope separately.

### Earlier batch after text support


On 20 December 2026 the [admission sweep](../labs/loopback/README.md#full-crm-admission)
of the compiled CLI inspected all 15 unchanged tables per direction with
both model routes closed. The [checked text adapter](#checked-text-in-hybrid-mode)
cleared the remaining catalog findings. The per-direction counts track
the progression through column support and text checks.

| Source | Earlier findings | After column support | After text support |
|---|---:|---:|---:|
| SQL Server | 78 | 3 | 0 |
| MySQL | 96 | 4 | 0 |
| PostgreSQL | 60 | 5 | 0 |

All three catalogs use case comparisons on company and department codes
and category slugs. The MySQL customer check also constrains the names
required by each customer type. PostgreSQL checks customer and employee
email addresses. Only these two fields in the full CRM have an explicit
email constraint.

The earlier autonomous Astra batch ran `smt create --generation hybrid`
once per direction with the full schema, isolated scratch databases,
insert scope, up to two pre-freeze repairs and three candidate attempts.
The same model served both roles. SMT made three test-author calls and
one translator call. No test or DDL repairs were needed.

**Three first-attempt passes, zero automatic recoveries, six preflight
blocks.** All 21 eligible model cases matched. Each passing direction
showed a successful insert on every table and a matching model-free
replay. Updates and deletes remain untested.

| Source and target | Model cases matched | Additional controls | Translator gaps verified |
|---|---:|---:|---:|
| SQL Server | 9 of 9 | 0 | None required |
| MySQL | 3 of 3 | 0 | 1 of 1, the order-item discount check |
| PostgreSQL | 9 of 9 | 6 of 6 | None required |

The six PostgreSQL controls probed a second at sign, missing dot and
whitespace separately for customers and employees. Both source runs
and the target identified `chk_cust_email` or `chk_emp_email` as
appropriate, with the same resulting data.

After this batch, review added a pre-freeze repair for a missing positive
email example, a PostgreSQL default locale check and explicit guards on
non-hybrid verification. The reviewed executable authenticated the three
original selections and replayed them on fresh scratch databases. All
three reproduced their original verdict with zero model calls. The new
missing-example repair has scripted regression coverage. Those three
replays used the original selections.

In that earlier batch six cross-engine pairs stopped at `typed_catalog_target_adapter_unavailable`.
Five first encountered the comparison rules of the company code.
PostgreSQL to MySQL first encountered an offset timestamp. The catalogs
also contained other declarations the earlier adapter could not project,
including SQL Server money and legacy types, MySQL ENUM and SET, and
PostgreSQL arrays and JSONB. These directions reached neither model.
Keep the separate [full CRM benchmark](live-acceptance.md#full-15-table-crm-acceptance).

### Shared insert domain

Renderer 26 adds a bounded fallback when the native type or collation
checks block a cross-engine hybrid insert suite. The reference copy keeps
the original declarations. SMT compares the target catalog with the
expected projection before running any test writes on the target. It retains the native
catalog fingerprint and compares the effects after every attempted write.

| Area | Scope of comparison |
|---|---|
| Text checks and keys | Use the supported ASCII alphabets and a specific target collation. PostgreSQL requires a recognized libc default locale with matching collation and character classification settings. Check expressions and bound columns must match, including case conversions, hex colors and email checks. Case, accent, padding and uniqueness rules outside the suite remain unverified. |
| Time | Test dates, including omitted literal defaults, use 2001 through 2036 and at most six fractional digits, within each column's precision. References cannot narrow time precision or bind a masked clock. Legacy SQL Server datetimes use whole minutes. Compare instants in UTC, including MySQL TIMESTAMP in a pinned UTC session. Stored offsets are outside the comparison. Clock defaults compare presence. MySQL automatic updates receive no update verdict. |
| Generated values | Unit identity sequences use the target generator. Explicit identity writes stay outside this scope. MySQL unsigned BIGINT identity values must fit signed BIGINT on PostgreSQL. Bind fixed UUIDs. A virtual expression may be stored. Check operands, arithmetic, result precision and scale, and the actual generated values. Division requires a decimal operand that survives projection. SMT refuses to drop a numeric cast that supplies the only decimal operand. |
| Storage | Preserve money as exact decimals, compare observed floating-point values without a tolerance, and use target large text or binary storage for legacy types. Native capacity limits and general rounding behaviour remain unverified. |
| Documents and labels | Compare JSON values independent of object key order and spacing, preserving number spellings and array order. Reject malformed Unicode in keys and values. PostgreSQL one-dimensional text and bigint arrays use JSON on MySQL and text on SQL Server. MySQL ENUM and SET tests use declared labels stored in target text. Invalid labels require separate qualification. |
| Names and indexes | Fold MySQL identifiers consistently and reject collisions. Allow an additional MySQL nonunique ascending support index only when its name and ordered columns match a foreign key and it is absent from the explicit index bindings. |

An insert-only pass applies to the frozen inserts and rejection cases.

### Shared write domain

The same storage, value and collation limits apply when all three operations
are requested and the entire schema admits a [connected scenario](experimental-ai-migration.md#connected-tables).
The source copy retains its own declarations. SMT verifies the projected
target catalog before evaluating any writes. It records the write scope in
the report and rechecks it when authenticating saved evidence.

1. Insert one row per table, parents first. Use the observed primary key
   for every subsequent selector, including all composite parts. A MySQL
   unsigned BIGINT generator with unit seed and increment can select its
   own row. A key outside signed 64-bit binding range stops verification.
   The compiler must be able to bind every key component. For example,
   a MySQL target needs a concrete instant to project an offset timestamp
   into UTC. A reference to an inserted key cannot supply that value
   before execution, so that key blocks the shared write scope.
2. Update one row per table. At least one assigned column must change.
   Explicit clock changes use two fixed values and compare exactly.
   Implicit clocks compare presence. Cross-engine MySQL `ON UPDATE`
   timestamps receive explicit values, leaving automatic refresh unverified.
3. Attempt to clear a required, writable non-key field wherever available.
   Both engines must reject the same column for the same reason, affect
   zero rows and leave every observed table unchanged. The sequence continues.
4. Delete each row, children first. Verify the affected count and remaining
   state after every step. This order leaves unexercised cascade paths open.

Independent rejection cases in the shared write domain use inserts only.
A short scenario, a missing selector or a partial operation list cannot use
this fallback. The separate CRM benchmark still covers additional negatives.

### Hybrid column support

The following scope applies to live catalogs with hybrid scratch
generation. The whole-script SQL grammar is unchanged.

| Area | What SMT checks |
|---|---|
| Exact storage | SQL Server and MySQL bounded binary types, MySQL blob tiers, native floating-point widths, and SQL Server legacy text, image, date/time and monetary types retain their native declarations on the same engine. The money snapshot keeps all four decimal places. |
| Structured data | MySQL JSON, ordered ENUM and SET labels, PostgreSQL JSONB, one-dimensional text and bigint array values, PostgreSQL UUIDs and SQL Server unique identifiers. Text array elements use lowercase ASCII alphanumerics excluding `null`. |
| Text | Fixed CHAR codes through 255 characters use exact-width uppercase ASCII letters and digits. Varying neutral strings through 8,000 characters are available on the same engine, with a 4,000-character limit on NVARCHAR and portable declarations. |
| Temporal | Local time on all engines, MySQL TIMESTAMP with native current-time defaults and matching automatic updates, and SQL Server temporal precision through seven fractional digits. |
| Defaults | Empty PostgreSQL JSON objects and arrays, fixed codes, enum or set labels, native UUID generators and offset-aware clocks. Random UUID columns require explicit values in every insert. Implicit clock snapshots compare presence. Explicit changes in connected writes compare actual values. |
| Identity | Hybrid generation carries SQL Server seed and increment and PostgreSQL mode, start, increment, bounds and cache. MySQL requires fresh InnoDB counter metadata and unit session offset and step. Advanced or custom counters and cycling sequences are refused. |
| Computed | Bound exact numeric arithmetic, including a conditional NULL branch, and two non-null text columns joined by one space on PostgreSQL and MySQL. Read-back checks the expression tree and storage mode. Generated columns cannot be assigned in test writes. |

These domains are deliberately limited. A matching engine is required
for the new native storage shapes except PostgreSQL and SQL Server UUIDs.
Seven fractional digits cannot be transferred to a six-digit target.
Existing collation rules, text predicate checks and per-engine key and row
budgets still apply. Model fragments cannot supply generated expressions.

A separate synthetic ledger exercised one scripted insert per engine
through native hybrid scratch, including read-back and model-free replay.
All three same-engine runs verified. This diagnostic included a calculated
total of `37.5`, a fixed currency default, and engine-specific values
including SQL Server `922337203685477.5807` and `12:12:12.1234567`.
It establishes no full CRM, update, delete or cross-engine verdict.

### Separate deterministic and MySQL checks

The ordinary deterministic CRM matrix passed nine of nine. The column
comparison passed criteria 1–6 across 176 columns. A separate MySQL probe
read back SQL Server `tinyint` values 0, 127, 128 and 255 as unsigned.
Computed-column equivalence is outside those six criteria.

On MySQL 8.4.13 a restricted builder created a four-table synthetic
schema both without gaps and with fixed test expressions. Both programs
kept three foreign keys, a check and a unique index while `ALTER` was
denied. Writer probes confirmed the default, check and foreign-key
rejections and cascading deletes. This tests statement layout. The [full CRM results](#full-crm-hybrid-admission)
cover insert behaviour separately.

## Offset timestamps

PostgreSQL `timestamptz(p)` and SQL Server `datetimeoffset(p)`, with p
from 0 to 6, form the `offset_timestamp` value kind. A test value is ISO
8601 with `Z` or an explicit offset of at most ±14:00, such as
`{"bind":"offset_timestamp","value":"2024-02-29T23:30:00.5+05:30"}`. It
is compared as an instant: snapshots read it as UTC wall-clock time, so
the session time zone does not matter. SQL Server's stored offset is not
compared; only the instant is. PostgreSQL `timestamptz` holds years
outside 0001 to 9999, which a SQL Server target cannot store, as with
dates and local timestamps; test values stay inside that range.

MySQL has no offset type: its `TIMESTAMP` depends on the session time
zone. The native pair rules refuse a MySQL target for offset columns.
The [shared insert domain](#shared-insert-domain) permits a bounded UTC
projection. SQL Server self-pairs also retain precision 7.
PostgreSQL `CURRENT_TIMESTAMP` and `now()` on an offset column map to
SQL Server `SYSDATETIMEOFFSET()`. SMT checks the native clock class on
read-back. Explicit clock casts or precision changes are refused.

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
