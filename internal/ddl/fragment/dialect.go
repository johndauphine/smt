package fragment

import "strings"

// dialect holds one target's lexical rules and allowlists. The tables are
// fixed at init and never modified, so Check is safe for concurrent use.
type dialect struct {
	name string

	// quoteOpen and quoteClose delimit the target's own quoted
	// identifiers. Other dialects' quotes are refused by the lexer.
	quoteOpen, quoteClose byte

	// concat lexes "||" as string concatenation (PostgreSQL only; MySQL
	// reads it as OR unless PIPES_AS_CONCAT is set).
	concat bool
	// booleans allows TRUE and FALSE.
	booleans bool
	// intervalLiteral allows INTERVAL '...' (PostgreSQL).
	intervalLiteral bool
	// foldLower folds bare identifiers to lower case before they are
	// matched against column names, as PostgreSQL does. Other targets
	// match bare names exactly, which is always correct for them.
	foldLower bool
	// notParen requires NOT's operand to be parenthesised (MySQL).
	notParen bool
	// sqlcmdVars refuses "$(" inside literals and quoted identifiers,
	// which sqlcmd would expand (SQL Server).
	sqlcmdVars bool
	// noFilter refuses index-filter gaps: the target has no partial
	// indexes (MySQL).
	noFilter bool
	// columnShape is the shape of a column reference and of NULL: either
	// shape where the target has a boolean type, a value on SQL Server,
	// where a predicate can never be a bare column.
	columnShape shape

	// niladic lists the clock words written without parentheses; true
	// marks those that also take one literal precision, as in
	// CURRENT_TIMESTAMP(3).
	niladic map[string]bool
	// reserved lists bare words, beyond the shared reserved set, that
	// never name a column on this target.
	reserved map[string]bool
	// functions is the function allowlist, by upper-case name.
	functions map[string]funcSpec
	// types is the type allowlist for type gaps and CAST, by upper-case
	// words joined with single spaces.
	types map[string]typeSpec
	// castTypes, when set, replaces types inside CAST (MySQL's CAST
	// accepts a different set of type names from its column types).
	castTypes map[string]typeSpec
}

// funcSpec is one allowlisted function: its argument count range, and
// whether its first argument is a fixed unit word or its only argument a
// literal precision.
type funcSpec struct {
	min, max int
	// unit, when set, is the set of lower-case unit words allowed as the
	// first argument (DATEADD(day, ...)). The unit counts toward min and
	// max.
	unit map[string]bool
	// precision marks functions whose only optional argument is a literal
	// fractional-seconds precision from 0 to 6.
	precision bool
	// even requires an even argument count (MySQL's JSON_OBJECT takes
	// key-value pairs).
	even bool
}

// typeSpec is one allowlisted type and its arguments.
type typeSpec struct {
	minArgs, maxArgs int
	// argPos is the number of words before the argument list, so
	// TIMESTAMP(3) WITH TIME ZONE has argPos 1 and CHARACTER VARYING(9)
	// has argPos 2.
	argPos int
	// firstMin and firstMax bound the first argument (length or
	// precision); secondMax bounds the second (scale), which may also not
	// exceed the first.
	firstMin, firstMax int
	secondMax          int
	// allowMax accepts MAX as the sole argument (SQL Server).
	allowMax bool
}

// Type spec helpers keep the tables readable.
func plain() typeSpec { return typeSpec{} }

// sized takes one optional argument after argPos words.
func sized(argPos, lo, hi int) typeSpec {
	return typeSpec{maxArgs: 1, argPos: argPos, firstMin: lo, firstMax: hi}
}

// required takes exactly one argument.
func required(lo, hi int) typeSpec {
	return typeSpec{minArgs: 1, maxArgs: 1, argPos: 1, firstMin: lo, firstMax: hi}
}

// decimal takes an optional precision and scale.
func decimal(maxPrecision, maxScale int) typeSpec {
	return typeSpec{maxArgs: 2, argPos: 1, firstMin: 1, firstMax: maxPrecision, secondMax: maxScale}
}

// withMax adds SQL Server's MAX argument.
func withMax(s typeSpec) typeSpec { s.allowMax = true; return s }

func set(words ...string) map[string]bool {
	m := make(map[string]bool, len(words))
	for _, w := range words {
		m[w] = true
	}
	return m
}

// reserved is the shared set of bare words that never name a column: the
// grammar's own keywords, statement and clause keywords, and names that
// read session or server state on some engine. A column with one of these
// names must be written as a quoted identifier.
var reserved = set(
	"AND", "OR", "NOT", "IS", "NULL", "IN", "BETWEEN", "LIKE", "ESCAPE",
	"CASE", "WHEN", "THEN", "ELSE", "END", "CAST", "AS", "TRUE", "FALSE",
	"INTERVAL", "COLLATE", "DEFAULT", "DISTINCT", "ALL", "ANY", "SOME",
	"EXISTS", "SELECT", "FROM", "WHERE", "GROUP", "ORDER", "BY", "HAVING",
	"LIMIT", "OFFSET", "UNION", "EXCEPT", "INTERSECT", "VALUES", "TABLE",
	"INTO", "SET", "UPDATE", "DELETE", "INSERT", "CREATE", "DROP", "ALTER",
	"EXEC", "EXECUTE", "CALL", "DO", "DECLARE", "BEGIN", "COMMIT",
	"ROLLBACK", "GRANT", "REVOKE", "WITH", "ON", "OVER", "PARTITION",
	"WINDOW", "NEXT", "VALUE", "FOR", "ARRAY", "ROW", "BINARY", "UNKNOWN",
	"SIMILAR", "ILIKE", "REGEXP", "RLIKE", "DIV", "MOD", "XOR", "AT",
	"ZONE", "USER", "CURRENT_USER", "SESSION_USER", "SYSTEM_USER",
	"CURRENT_ROLE", "CURRENT_SCHEMA", "CURRENT_CATALOG", "CURRENT_PATH",
	"CURRENT_TIMESTAMP", "CURRENT_DATE", "CURRENT_TIME", "LOCALTIME",
	"LOCALTIMESTAMP", "UTC_DATE", "UTC_TIME", "UTC_TIMESTAMP", "IDENTITY",
	"NULLIF", "COALESCE", "OPENROWSET", "OPENQUERY", "OPENDATASOURCE",
	"CONTAINS", "FREETEXT", "TRY_CAST", "CONVERT", "SYSDATE",
)

// words splits a space-separated word list into a set.
func words(list string) map[string]bool { return set(strings.Fields(list)...) }

// Per-target reserved words. A bare word in one of these lists never
// names a column; the column must be written as a quoted identifier.
//
// pgReserved is PostgreSQL 16's pg_get_keywords() with catcode R, T or C
// (every keyword that is not fully unreserved), plus the SQL/JSON words
// later releases reserve.
const pgReserved = `ALL ANALYSE ANALYZE AND ANY ARRAY AS ASC ASYMMETRIC AUTHORIZATION BETWEEN BIGINT BINARY BIT BOOLEAN BOTH CASE CAST CHAR CHARACTER CHECK COALESCE COLLATE COLLATION COLUMN CONCURRENTLY CONSTRAINT CREATE CROSS CURRENT_CATALOG CURRENT_DATE CURRENT_ROLE CURRENT_SCHEMA CURRENT_TIME CURRENT_TIMESTAMP CURRENT_USER DEC DECIMAL DEFAULT DEFERRABLE DESC DISTINCT DO ELSE END EXCEPT EXISTS EXTRACT FALSE FETCH FLOAT FOR FOREIGN FREEZE FROM FULL GRANT GREATEST GROUP GROUPING HAVING ILIKE IN INITIALLY INNER INOUT INT INTEGER INTERSECT INTERVAL INTO IS ISNULL JOIN JSON_ARRAY JSON_ARRAYAGG JSON_OBJECT JSON_OBJECTAGG LATERAL LEADING LEAST LEFT LIKE LIMIT LOCALTIME LOCALTIMESTAMP NATIONAL NATURAL NCHAR NONE NORMALIZE NOT NOTNULL NULL NULLIF NUMERIC OFFSET ON ONLY OR ORDER OUT OUTER OVERLAPS OVERLAY PLACING POSITION PRECISION PRIMARY REAL REFERENCES RETURNING RIGHT ROW SELECT SESSION_USER SETOF SIMILAR SMALLINT SOME SUBSTRING SYMMETRIC SYSTEM_USER TABLE TABLESAMPLE THEN TIME TIMESTAMP TO TRAILING TREAT TRIM TRUE UNION UNIQUE USER USING VALUES VARCHAR VARIADIC VERBOSE WHEN WHERE WINDOW WITH XMLATTRIBUTES XMLCONCAT XMLELEMENT XMLEXISTS XMLFOREST XMLNAMESPACES XMLPARSE XMLPI XMLROOT XMLSERIALIZE XMLTABLE JSON JSON_EXISTS JSON_QUERY JSON_SCALAR JSON_SERIALIZE JSON_TABLE JSON_VALUE MERGE_ACTION`

// mssqlReserved is SQL Server's documented reserved keyword list. Client
// commands such as sqlcmd's GO need no entry: they act only at the start of
// a line, and a fragment is one line inside SMT's own text.
const mssqlReserved = `ADD ALL ALTER AND ANY AS ASC AUTHORIZATION BACKUP BEGIN BETWEEN BREAK BROWSE BULK BY CASCADE CASE CHECK CHECKPOINT CLOSE CLUSTERED COALESCE COLLATE COLUMN COMMIT COMPUTE CONSTRAINT CONTAINS CONTAINSTABLE CONTINUE CONVERT CREATE CROSS CURRENT CURRENT_DATE CURRENT_TIME CURRENT_TIMESTAMP CURRENT_USER CURSOR DATABASE DBCC DEALLOCATE DECLARE DEFAULT DELETE DENY DESC DISK DISTINCT DISTRIBUTED DOUBLE DROP DUMP ELSE END ERRLVL ESCAPE EXCEPT EXEC EXECUTE EXISTS EXIT EXTERNAL FETCH FILE FILLFACTOR FOR FOREIGN FREETEXT FREETEXTTABLE FROM FULL FUNCTION GOTO GRANT GROUP HAVING HOLDLOCK IDENTITY IDENTITY_INSERT IDENTITYCOL IF IN INDEX INNER INSERT INTERSECT INTO IS JOIN KEY KILL LEFT LIKE LINENO LOAD MERGE NATIONAL NOCHECK NONCLUSTERED NOT NULL NULLIF OF OFF OFFSETS ON OPEN OPENDATASOURCE OPENQUERY OPENROWSET OPENXML OPTION OR ORDER OUTER OVER PERCENT PIVOT PLAN PRECISION PRIMARY PRINT PROC PROCEDURE PUBLIC RAISERROR READ READTEXT RECONFIGURE REFERENCES REPLICATION RESTORE RESTRICT RETURN REVERT REVOKE RIGHT ROLLBACK ROWCOUNT ROWGUIDCOL RULE SAVE SCHEMA SECURITYAUDIT SELECT SEMANTICKEYPHRASETABLE SEMANTICSIMILARITYDETAILSTABLE SEMANTICSIMILARITYTABLE SESSION_USER SET SETUSER SHUTDOWN SOME STATISTICS SYSTEM_USER TABLE TABLESAMPLE TEXTSIZE THEN TO TOP TRAN TRANSACTION TRIGGER TRUNCATE TRY_CONVERT TSEQUAL UNION UNIQUE UNPIVOT UPDATE UPDATETEXT USE USER VALUES VARYING VIEW WAITFOR WHEN WHERE WHILE WITH WITHIN WRITETEXT`

// mysqlReserved is MySQL 8.0's information_schema.KEYWORDS with RESERVED =
// 1, plus words later releases reserve and the SELECT modifiers MySQL
// cannot read as a column right after SELECT. The mysql client's own commands
// (DELIMITER, SOURCE, ...) act only at the start of a line, which a
// fragment can never reach.
const mysqlReserved = `ACCESSIBLE ADD ALL ALTER ANALYZE AND AS ASC ASENSITIVE BEFORE BETWEEN BIGINT BINARY BLOB BOTH BY CALL CASCADE CASE CHANGE CHAR CHARACTER CHECK COLLATE COLUMN CONDITION CONSTRAINT CONTINUE CONVERT CREATE CROSS CUBE CUME_DIST CURRENT_DATE CURRENT_TIME CURRENT_TIMESTAMP CURRENT_USER CURSOR DATABASE DATABASES DAY_HOUR DAY_MICROSECOND DAY_MINUTE DAY_SECOND DEC DECIMAL DECLARE DEFAULT DELAYED DELETE DENSE_RANK DESC DESCRIBE DETERMINISTIC DISTINCT DISTINCTROW DIV DOUBLE DROP DUAL EACH ELSE ELSEIF EMPTY ENCLOSED ESCAPED EXCEPT EXISTS EXIT EXPLAIN FALSE FETCH FIRST_VALUE FLOAT FLOAT4 FLOAT8 FOR FORCE FOREIGN FROM FULLTEXT FUNCTION GENERATED GET GRANT GROUP GROUPING GROUPS HAVING HIGH_PRIORITY HOUR_MICROSECOND HOUR_MINUTE HOUR_SECOND IF IGNORE IN INDEX INFILE INNER INOUT INSENSITIVE INSERT INT INT1 INT2 INT3 INT4 INT8 INTEGER INTERSECT INTERVAL INTO IO_AFTER_GTIDS IO_BEFORE_GTIDS IS ITERATE JOIN JSON_TABLE KEY KEYS KILL LAG LAST_VALUE LATERAL LEAD LEADING LEAVE LEFT LIKE LIMIT LINEAR LINES LOAD LOCALTIME LOCALTIMESTAMP LOCK LONG LONGBLOB LONGTEXT LOOP LOW_PRIORITY MASTER_BIND MASTER_SSL_VERIFY_SERVER_CERT MATCH MAXVALUE MEDIUMBLOB MEDIUMINT MEDIUMTEXT MIDDLEINT MINUTE_MICROSECOND MINUTE_SECOND MOD MODIFIES NATURAL NO_WRITE_TO_BINLOG NOT NTH_VALUE NTILE NULL NUMERIC OF ON OPTIMIZE OPTIMIZER_COSTS OPTION OPTIONALLY OR ORDER OUT OUTER OUTFILE OVER PARTITION PERCENT_RANK PRECISION PRIMARY PROCEDURE PURGE RANGE RANK READ READ_WRITE READS REAL RECURSIVE REFERENCES REGEXP RELEASE RENAME REPEAT REPLACE REQUIRE RESIGNAL RESTRICT RETURN REVOKE RIGHT RLIKE ROW ROW_NUMBER ROWS SCHEMA SCHEMAS SECOND_MICROSECOND SELECT SENSITIVE SEPARATOR SET SHOW SIGNAL SMALLINT SPATIAL SPECIFIC SQL SQL_BIG_RESULT SQL_CALC_FOUND_ROWS SQL_SMALL_RESULT SQLEXCEPTION SQLSTATE SQLWARNING SSL STARTING STORED STRAIGHT_JOIN SYSTEM TABLE TERMINATED THEN TINYBLOB TINYINT TINYTEXT TO TRAILING TRIGGER TRUE UNDO UNION UNIQUE UNLOCK UNSIGNED UPDATE USAGE USE USING UTC_DATE UTC_TIME UTC_TIMESTAMP VALUES VARBINARY VARCHAR VARCHARACTER VARYING VIRTUAL WHEN WHERE WHILE WINDOW WITH WRITE XOR YEAR_MONTH ZEROFILL LIBRARY MANUAL PARALLEL QUALIFY TABLESAMPLE SQL_BUFFER_RESULT SQL_CACHE SQL_NO_CACHE`

// Unit words for DATEADD-style functions. PostgreSQL has none: it takes
// units as strings, as in date_part('day', x).
var (
	mssqlUnits = set("year", "quarter", "month", "dayofyear", "day", "week",
		"weekday", "hour", "minute", "second", "millisecond", "microsecond",
		"nanosecond")
	mysqlUnits = set("microsecond", "second", "minute", "hour", "day",
		"week", "month", "quarter", "year")
)

var dialects = map[string]*dialect{
	"postgres": {
		name:      "postgres",
		quoteOpen: '"', quoteClose: '"',
		concat:          true,
		booleans:        true,
		intervalLiteral: true,
		foldLower:       true,
		columnShape:     shapeAny,
		niladic: map[string]bool{
			"CURRENT_TIMESTAMP": true, "CURRENT_TIME": true,
			"LOCALTIMESTAMP": true, "LOCALTIME": true, "CURRENT_DATE": false,
		},
		reserved: words(pgReserved),
		functions: map[string]funcSpec{
			"ABS": {min: 1, max: 1}, "ROUND": {min: 1, max: 2},
			"CEIL": {min: 1, max: 1}, "CEILING": {min: 1, max: 1},
			"FLOOR": {min: 1, max: 1}, "TRUNC": {min: 1, max: 2},
			"MOD": {min: 2, max: 2}, "POWER": {min: 2, max: 2},
			"SQRT": {min: 1, max: 1}, "SIGN": {min: 1, max: 1},
			"GREATEST": {min: 1, max: maxArgs}, "LEAST": {min: 1, max: maxArgs},
			"COALESCE": {min: 1, max: maxArgs}, "NULLIF": {min: 2, max: 2},
			"LENGTH": {min: 1, max: 1}, "CHAR_LENGTH": {min: 1, max: 1},
			"LOWER": {min: 1, max: 1}, "UPPER": {min: 1, max: 1},
			"BTRIM": {min: 1, max: 2}, "LTRIM": {min: 1, max: 2},
			"RTRIM": {min: 1, max: 2}, "SUBSTR": {min: 2, max: 3},
			"LEFT": {min: 2, max: 2}, "RIGHT": {min: 2, max: 2},
			"REPLACE": {min: 3, max: 3}, "CONCAT": {min: 1, max: maxArgs},
			"STRPOS": {min: 2, max: 2}, "MD5": {min: 1, max: 1},
			"NOW": {min: 0, max: 0}, "CLOCK_TIMESTAMP": {min: 0, max: 0},
			"STATEMENT_TIMESTAMP":   {min: 0, max: 0},
			"TRANSACTION_TIMESTAMP": {min: 0, max: 0},
			"DATE_TRUNC":            {min: 2, max: 2}, "DATE_PART": {min: 2, max: 2},
			"TIMEZONE": {min: 2, max: 2}, "TO_CHAR": {min: 2, max: 2},
			"GEN_RANDOM_UUID": {min: 0, max: 0},
		},
		types: map[string]typeSpec{
			"SMALLINT": plain(), "INTEGER": plain(), "INT": plain(),
			"BIGINT": plain(), "INT2": plain(), "INT4": plain(), "INT8": plain(),
			"NUMERIC": decimal(1000, 1000), "DECIMAL": decimal(1000, 1000),
			"REAL": plain(), "DOUBLE PRECISION": plain(), "FLOAT": sized(1, 1, 53),
			"FLOAT4": plain(), "FLOAT8": plain(),
			"BOOLEAN": plain(), "BOOL": plain(), "TEXT": plain(),
			"VARCHAR":           sized(1, 1, 10485760),
			"CHARACTER VARYING": sized(2, 1, 10485760),
			"CHAR":              sized(1, 1, 10485760), "CHARACTER": sized(1, 1, 10485760),
			"BYTEA": plain(), "DATE": plain(), "UUID": plain(),
			"JSON": plain(), "JSONB": plain(), "INTERVAL": plain(),
			"TIME": sized(1, 0, 6), "TIME WITHOUT TIME ZONE": sized(1, 0, 6),
			"TIME WITH TIME ZONE": sized(1, 0, 6), "TIMETZ": sized(1, 0, 6),
			"TIMESTAMP": sized(1, 0, 6), "TIMESTAMP WITHOUT TIME ZONE": sized(1, 0, 6),
			"TIMESTAMP WITH TIME ZONE": sized(1, 0, 6), "TIMESTAMPTZ": sized(1, 0, 6),
		},
	},
	"mssql": {
		name:      "mssql",
		quoteOpen: '[', quoteClose: ']',
		sqlcmdVars:  true,
		columnShape: shapeValue,
		niladic:     map[string]bool{"CURRENT_TIMESTAMP": false},
		reserved:    words(mssqlReserved),
		functions: map[string]funcSpec{
			"ABS": {min: 1, max: 1}, "ROUND": {min: 2, max: 3},
			"CEILING": {min: 1, max: 1}, "FLOOR": {min: 1, max: 1},
			"POWER": {min: 2, max: 2}, "SQRT": {min: 1, max: 1},
			"SQUARE": {min: 1, max: 1}, "SIGN": {min: 1, max: 1},
			"COALESCE": {min: 2, max: maxArgs}, "NULLIF": {min: 2, max: 2},
			"ISNULL": {min: 2, max: 2},
			"LEN":    {min: 1, max: 1}, "DATALENGTH": {min: 1, max: 1},
			"LOWER": {min: 1, max: 1}, "UPPER": {min: 1, max: 1},
			"LTRIM": {min: 1, max: 1}, "RTRIM": {min: 1, max: 1},
			"SUBSTRING": {min: 3, max: 3}, "LEFT": {min: 2, max: 2},
			"RIGHT": {min: 2, max: 2}, "REPLACE": {min: 3, max: 3},
			"CONCAT": {min: 2, max: maxArgs}, "CHARINDEX": {min: 2, max: 3},
			"GETDATE": {min: 0, max: 0}, "GETUTCDATE": {min: 0, max: 0},
			"SYSDATETIME": {min: 0, max: 0}, "SYSUTCDATETIME": {min: 0, max: 0},
			"SYSDATETIMEOFFSET": {min: 0, max: 0}, "NEWID": {min: 0, max: 0},
			"DATEADD":  {min: 3, max: 3, unit: mssqlUnits},
			"DATEDIFF": {min: 3, max: 3, unit: mssqlUnits},
			"DATEPART": {min: 2, max: 2, unit: mssqlUnits},
			"YEAR":     {min: 1, max: 1}, "MONTH": {min: 1, max: 1},
			"DAY": {min: 1, max: 1}, "EOMONTH": {min: 1, max: 2},
			"DATEFROMPARTS": {min: 3, max: 3},
		},
		types: map[string]typeSpec{
			"TINYINT": plain(), "SMALLINT": plain(), "INT": plain(),
			"BIGINT": plain(), "BIT": plain(),
			"DECIMAL": decimal(38, 38), "NUMERIC": decimal(38, 38),
			"MONEY": plain(), "SMALLMONEY": plain(), "FLOAT": sized(1, 1, 53),
			"REAL": plain(), "DATE": plain(), "TIME": sized(1, 0, 7),
			"DATETIME": plain(), "DATETIME2": sized(1, 0, 7),
			"DATETIMEOFFSET": sized(1, 0, 7), "SMALLDATETIME": plain(),
			"CHAR": sized(1, 1, 8000), "VARCHAR": withMax(sized(1, 1, 8000)),
			"NCHAR": sized(1, 1, 4000), "NVARCHAR": withMax(sized(1, 1, 4000)),
			"BINARY": sized(1, 1, 8000), "VARBINARY": withMax(sized(1, 1, 8000)),
			"UNIQUEIDENTIFIER": plain(),
		},
	},
	"mysql": {
		name:      "mysql",
		quoteOpen: '`', quoteClose: '`',
		noFilter:    true,
		booleans:    true,
		notParen:    true,
		columnShape: shapeAny,
		niladic: map[string]bool{
			"CURRENT_TIMESTAMP": true, "CURRENT_TIME": true,
			"LOCALTIMESTAMP": true, "LOCALTIME": true, "CURRENT_DATE": false,
		},
		reserved: words(mysqlReserved),
		functions: map[string]funcSpec{
			"ABS": {min: 1, max: 1}, "ROUND": {min: 1, max: 2},
			"CEIL": {min: 1, max: 1}, "CEILING": {min: 1, max: 1},
			"FLOOR": {min: 1, max: 1}, "TRUNCATE": {min: 2, max: 2},
			"MOD": {min: 2, max: 2}, "POW": {min: 2, max: 2},
			"POWER": {min: 2, max: 2}, "SQRT": {min: 1, max: 1},
			"SIGN":     {min: 1, max: 1},
			"GREATEST": {min: 2, max: maxArgs}, "LEAST": {min: 2, max: maxArgs},
			"COALESCE": {min: 1, max: maxArgs}, "NULLIF": {min: 2, max: 2},
			"IFNULL": {min: 2, max: 2},
			"LENGTH": {min: 1, max: 1}, "CHAR_LENGTH": {min: 1, max: 1},
			"LOWER": {min: 1, max: 1}, "UPPER": {min: 1, max: 1},
			"LTRIM": {min: 1, max: 1}, "RTRIM": {min: 1, max: 1},
			"SUBSTRING": {min: 2, max: 3}, "SUBSTR": {min: 2, max: 3},
			"LEFT": {min: 2, max: 2}, "RIGHT": {min: 2, max: 2},
			"REPLACE": {min: 3, max: 3}, "CONCAT": {min: 1, max: maxArgs},
			"CONCAT_WS": {min: 2, max: maxArgs}, "LOCATE": {min: 2, max: 3},
			"NOW":           {max: 1, precision: true},
			"CURTIME":       {max: 1, precision: true},
			"UTC_TIMESTAMP": {max: 1, precision: true},
			"CURDATE":       {min: 0, max: 0}, "UTC_DATE": {min: 0, max: 0},
			"UUID": {min: 0, max: 0}, "UUID_TO_BIN": {min: 1, max: 2},
			"YEAR": {min: 1, max: 1}, "MONTH": {min: 1, max: 1},
			"DAY": {min: 1, max: 1}, "DATE": {min: 1, max: 1},
			"DATE_FORMAT":   {min: 2, max: 2},
			"TIMESTAMPADD":  {min: 3, max: 3, unit: mysqlUnits},
			"TIMESTAMPDIFF": {min: 3, max: 3, unit: mysqlUnits},
			"JSON_OBJECT":   {min: 0, max: maxArgs, even: true}, "JSON_ARRAY": {min: 0, max: maxArgs},
		},
		types: map[string]typeSpec{
			"TINYINT": plain(), "SMALLINT": plain(), "MEDIUMINT": plain(),
			"INT": plain(), "INTEGER": plain(), "BIGINT": plain(),
			"TINYINT UNSIGNED": plain(), "SMALLINT UNSIGNED": plain(),
			"MEDIUMINT UNSIGNED": plain(), "INT UNSIGNED": plain(),
			"INTEGER UNSIGNED": plain(), "BIGINT UNSIGNED": plain(),
			"DECIMAL": decimal(65, 30), "NUMERIC": decimal(65, 30),
			"DECIMAL UNSIGNED": decimal(65, 30),
			"FLOAT":            plain(), "DOUBLE": plain(), "BOOLEAN": plain(), "BOOL": plain(),
			"BIT":  sized(1, 1, 64),
			"CHAR": sized(1, 0, 255), "VARCHAR": required(0, 65535),
			"BINARY": sized(1, 0, 255), "VARBINARY": required(0, 65535),
			"TINYTEXT": plain(), "TEXT": plain(), "MEDIUMTEXT": plain(),
			"LONGTEXT": plain(), "TINYBLOB": plain(), "BLOB": plain(),
			"MEDIUMBLOB": plain(), "LONGBLOB": plain(), "DATE": plain(),
			"TIME": sized(1, 0, 6), "DATETIME": sized(1, 0, 6),
			"TIMESTAMP": sized(1, 0, 6), "YEAR": plain(), "JSON": plain(),
		},
		castTypes: map[string]typeSpec{
			"SIGNED": plain(), "SIGNED INTEGER": plain(), "UNSIGNED": plain(),
			"UNSIGNED INTEGER": plain(), "CHAR": sized(1, 0, 65535),
			"BINARY": sized(1, 0, 65535), "DATE": plain(),
			"DATETIME": sized(1, 0, 6), "TIME": sized(1, 0, 6),
			"DECIMAL": decimal(65, 30), "DOUBLE": plain(), "JSON": plain(),
		},
	},
}
