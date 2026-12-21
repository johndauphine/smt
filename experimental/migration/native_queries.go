package migration

// PostgreSQL 15 added database locale providers. Older catalogs lack
// datlocprovider, so read the field by name through the catalog row's JSON.
// A non-libc provider can use a locale unrelated to datcollate/datctype.
const postgresLibcLocale = `db.datcollate=db.datctype AND
	COALESCE((pg_catalog.to_jsonb(db)->>'datlocprovider')='c',
		pg_catalog.current_setting('server_version_num')::integer < 150000)`

// Each table-level query takes schema and table as bound values. These are
// system metadata queries. No identifiers from the source are interpolated.
var postgresCatalogQueries = catalogQueries{
	minimumMajor: 12,
	settingNames: []string{"lc_collate", "timezone", "server_encoding", "standard_conforming_strings"},
	environment: `SELECT pg_catalog.current_setting('server_version'),
	CASE WHEN ` + postgresLibcLocale + ` THEN db.datcollate ELSE 'unsupported:'||db.datcollate END,
	pg_catalog.current_setting('TimeZone'), pg_catalog.current_setting('server_encoding'), pg_catalog.current_setting('standard_conforming_strings')
	FROM pg_catalog.pg_database db WHERE db.datname=pg_catalog.current_database()`,
	tables: `SELECT c.relname FROM pg_catalog.pg_class c JOIN pg_catalog.pg_namespace n ON n.oid=c.relnamespace
	WHERE n.nspname=$1 AND c.relkind IN ('r','p','f') ORDER BY c.relname`,
	columns: `SELECT a.attname,a.attnum,CASE WHEN typ.typnamespace='pg_catalog'::pg_catalog.regnamespace
	THEN pg_catalog.format_type(a.atttypid,a.atttypmod) ELSE 'unsupported:'||pg_catalog.format_type(a.atttypid,a.atttypmod) END,ic.character_maximum_length,
	ic.numeric_precision,ic.numeric_scale,ic.datetime_precision,NOT a.attnotnull,false,
	CASE WHEN a.attgenerated='' AND a.attidentity='' THEN pg_catalog.pg_get_expr(d.adbin,d.adrelid) END,
	CASE WHEN coll.oid IS NULL THEN '' WHEN coll.collnamespace='pg_catalog'::pg_catalog.regnamespace AND coll.collname='C'
	THEN 'pg_catalog.C'
	WHEN coll.collisdeterministic AND coll.collname='default' AND
		(coll.collnamespace<>'pg_catalog'::pg_catalog.regnamespace OR EXISTS (
			SELECT 1 FROM pg_catalog.pg_database db WHERE db.datname=pg_catalog.current_database()
			AND NOT (` + postgresLibcLocale + `)))
	THEN 'other:custom_default'
	WHEN coll.collisdeterministic THEN 'other:'||coll.collname ELSE 'nondeterministic:'||coll.collname END,CASE WHEN a.attgenerated<>'' THEN COALESCE(pg_catalog.pg_get_expr(d.adbin,d.adrelid),'') ELSE '' END,
	a.attgenerated='s', CASE a.attidentity WHEN 'a' THEN 'always' WHEN 'd' THEN 'by_default' END,
	ic.identity_start,ic.identity_increment,ic.identity_minimum,ic.identity_maximum,seq.seqcache::text,
	COALESCE(ic.identity_cycle='YES',false),false
	FROM pg_catalog.pg_attribute a
	JOIN pg_catalog.pg_class t ON t.oid=a.attrelid
	JOIN pg_catalog.pg_type typ ON typ.oid=a.atttypid
	JOIN pg_catalog.pg_namespace n ON n.oid=t.relnamespace
	LEFT JOIN information_schema.columns ic ON ic.table_schema=n.nspname AND ic.table_name=t.relname AND ic.column_name=a.attname
	LEFT JOIN pg_catalog.pg_attrdef d ON d.adrelid=t.oid AND d.adnum=a.attnum
	LEFT JOIN pg_catalog.pg_collation coll ON coll.oid=a.attcollation
	LEFT JOIN pg_catalog.pg_depend dep ON a.attidentity<>'' AND dep.refclassid='pg_catalog.pg_class'::pg_catalog.regclass
	AND dep.classid='pg_catalog.pg_class'::pg_catalog.regclass AND dep.refobjid=t.oid AND dep.refobjsubid=a.attnum AND dep.deptype='i'
	LEFT JOIN pg_catalog.pg_sequence seq ON seq.seqrelid=dep.objid
	WHERE n.nspname=$1 AND t.relname=$2 AND a.attnum>0 AND NOT a.attisdropped ORDER BY a.attnum`,
	objects: `WITH t AS (
	SELECT c.oid FROM pg_catalog.pg_class c JOIN pg_catalog.pg_namespace n ON n.oid=c.relnamespace
	WHERE n.nspname=$1 AND c.relname=$2
	), object_constraints AS (
	SELECT con.conname AS name, CASE con.contype WHEN 'p' THEN 'primary' WHEN 'u' THEN 'unique'
	WHEN 'f' THEN 'foreign' WHEN 'c' THEN 'check' ELSE 'other' END AS kind,
	CASE WHEN con.contype='c' THEN 0 ELSE COALESCE(k.ord,0) END AS ordinal,
	CASE WHEN con.contype='c' THEN '' ELSE COALESCE(a.attname,'') END AS col,
	false AS descending, COALESCE(rn.nspname,'') AS ref_schema, COALESCE(r.relname,'') AS ref_table,
	COALESCE(ra.attname,'') AS ref_col,
	CASE con.confupdtype WHEN 'a' THEN 'NO ACTION' WHEN 'r' THEN 'RESTRICT' WHEN 'c' THEN 'CASCADE'
	WHEN 'n' THEN 'SET NULL' WHEN 'd' THEN 'SET DEFAULT' ELSE '' END AS on_update,
	CASE con.confdeltype WHEN 'a' THEN 'NO ACTION' WHEN 'r' THEN 'RESTRICT' WHEN 'c' THEN 'CASCADE'
	WHEN 'n' THEN 'SET NULL' WHEN 'd' THEN 'SET DEFAULT' ELSE '' END AS on_delete,
	COALESCE(pg_catalog.pg_get_constraintdef(con.oid,false),'') AS definition, '' AS predicate,
	true AS enabled, con.convalidated AS trusted, con.condeferrable AS deferred
	FROM t JOIN pg_catalog.pg_constraint con ON con.conrelid=t.oid
	LEFT JOIN LATERAL pg_catalog.unnest(con.conkey) WITH ORDINALITY k(att,ord) ON con.contype<>'c'
	LEFT JOIN pg_catalog.pg_attribute a ON a.attrelid=t.oid AND a.attnum=k.att
	LEFT JOIN pg_catalog.pg_class r ON r.oid=con.confrelid LEFT JOIN pg_catalog.pg_namespace rn ON rn.oid=r.relnamespace
	LEFT JOIN pg_catalog.pg_attribute ra ON ra.attrelid=r.oid AND ra.attnum=con.confkey[k.ord::int]
	), key_indexes AS (
	SELECT idx.relname,CASE WHEN i.indisunique THEN 'unique_index' ELSE 'index' END,k.ord,COALESCE(a.attname,''),
	COALESCE((i.indoption[(k.ord-1)::int]&1)<>0,false),'','','','','',pg_catalog.pg_get_indexdef(i.indexrelid),
	COALESCE(pg_catalog.pg_get_expr(i.indpred,i.indrelid),''),i.indisready,i.indisvalid,false
	FROM t JOIN pg_catalog.pg_index i ON i.indrelid=t.oid JOIN pg_catalog.pg_class idx ON idx.oid=i.indexrelid
	CROSS JOIN LATERAL pg_catalog.unnest(i.indkey) WITH ORDINALITY k(att,ord)
	LEFT JOIN pg_catalog.pg_attribute a ON a.attrelid=t.oid AND a.attnum=k.att
	WHERE NOT EXISTS (SELECT 1 FROM pg_catalog.pg_constraint con WHERE con.conindid=i.indexrelid AND con.conrelid=t.oid AND con.contype IN ('p','u','x'))
	) SELECT * FROM object_constraints UNION ALL SELECT * FROM key_indexes ORDER BY kind,name,ordinal`,
	blockers: `WITH t AS (SELECT c.oid,c.relkind,c.relpersistence,c.relrowsecurity,c.relispartition
	FROM pg_catalog.pg_class c JOIN pg_catalog.pg_namespace n ON n.oid=c.relnamespace WHERE n.nspname=$1 AND c.relname=$2)
	SELECT '' AS object, 'non_plain_table' AS reason FROM t WHERE relkind<>'r' OR relpersistence<>'p' OR relrowsecurity OR relispartition
	UNION ALL SELECT '', 'inheritance_requires_adapter' FROM t JOIN pg_catalog.pg_inherits inh ON t.oid IN (inh.inhrelid,inh.inhparent)
	UNION ALL SELECT tgname,'trigger_requires_adapter' FROM t JOIN pg_catalog.pg_trigger g ON g.tgrelid=t.oid WHERE NOT g.tgisinternal
	UNION ALL SELECT idx.relname,'index_features_require_adapter' FROM t JOIN pg_catalog.pg_index i ON i.indrelid=t.oid
	JOIN pg_catalog.pg_class idx ON idx.oid=i.indexrelid JOIN pg_catalog.pg_am am ON am.oid=idx.relam
	WHERE i.indexprs IS NOT NULL OR i.indnkeyatts<>i.indnatts OR am.amname<>'btree'
	OR pg_catalog.pg_get_indexdef(i.indexrelid) LIKE '%NULLS NOT DISTINCT%' ORDER BY 1,2`,
}

// The object UNION combines catalog column types and database-collated SQL
// text. Alias the key column and collate mixed text explicitly before UNION.
var mssqlCatalogQueries = catalogQueries{
	minimumMajor: 14,
	settingNames: []string{"collation", "compatibility_level", "ansi_nulls", "quoted_identifier", "arithabort", "ansi_warnings"},
	environment: `SELECT CONVERT(nvarchar(128),SERVERPROPERTY('ProductVersion')),d.collation_name,
	CONVERT(varchar(12),d.compatibility_level),CONVERT(varchar(12),SESSIONPROPERTY('ANSI_NULLS')),
	CONVERT(varchar(12),SESSIONPROPERTY('QUOTED_IDENTIFIER')),CONVERT(varchar(12),SESSIONPROPERTY('ARITHABORT')),
	CONVERT(varchar(12),SESSIONPROPERTY('ANSI_WARNINGS')) FROM sys.databases d WHERE d.database_id=DB_ID()`,
	tables: `SELECT t.name FROM sys.tables t JOIN sys.schemas s ON s.schema_id=t.schema_id WHERE s.name=@p1 ORDER BY t.name`,
	columns: `SELECT c.name,c.column_id,ty.name,CONVERT(bigint,c.max_length),CONVERT(bigint,c.precision),CONVERT(bigint,c.scale),
	CASE WHEN ty.name IN ('time','datetime2','datetimeoffset') THEN CONVERT(bigint,c.scale) END,
	c.is_nullable,CONVERT(bit,CASE WHEN ty.name='tinyint' THEN 1 ELSE 0 END),d.definition,COALESCE(c.collation_name,''),
	COALESCE(cc.definition,''),COALESCE(cc.is_persisted,0),CASE WHEN c.is_identity=1 THEN 'identity' END,
	CONVERT(varchar(64),i.seed_value),CONVERT(varchar(64),i.increment_value),NULL,NULL,NULL,CONVERT(bit,0),CONVERT(bit,0)
	FROM sys.tables t JOIN sys.schemas s ON s.schema_id=t.schema_id JOIN sys.columns c ON c.object_id=t.object_id
	JOIN sys.types ty ON ty.user_type_id=c.user_type_id
	LEFT JOIN sys.computed_columns cc ON cc.object_id=c.object_id AND cc.column_id=c.column_id
	LEFT JOIN sys.default_constraints d ON d.object_id=c.default_object_id
	LEFT JOIN sys.identity_columns i ON i.object_id=c.object_id AND i.column_id=c.column_id
	WHERE s.name=@p1 AND t.name=@p2 ORDER BY c.column_id`,
	objects: `WITH t AS (SELECT t.object_id FROM sys.tables t JOIN sys.schemas s ON s.schema_id=t.schema_id
	WHERE s.name=@p1 AND t.name=@p2)
	SELECT i.name AS name, CASE WHEN i.is_primary_key=1 THEN 'primary' WHEN i.is_unique_constraint=1 THEN 'unique' WHEN i.is_unique=1 THEN 'unique_index' ELSE 'index' END AS kind,
	CONVERT(int,k.key_ordinal) AS ordinal,c.name AS key_column,k.is_descending_key,'','','','','',i.type_desc COLLATE DATABASE_DEFAULT,COALESCE(i.filter_definition,'') COLLATE DATABASE_DEFAULT,
	CASE WHEN i.is_disabled=0 THEN 1 ELSE 0 END,CASE WHEN i.is_hypothetical=0 THEN 1 ELSE 0 END,CONVERT(bit,0)
	FROM t JOIN sys.indexes i ON i.object_id=t.object_id
	JOIN sys.index_columns k ON k.object_id=i.object_id AND k.index_id=i.index_id
	JOIN sys.columns c ON c.object_id=t.object_id AND c.column_id=k.column_id WHERE k.key_ordinal>0
	UNION ALL SELECT f.name,'foreign',k.constraint_column_id,c.name,CONVERT(bit,0),rs.name,rt.name,rc.name,
	REPLACE(f.update_referential_action_desc,'_',' ') COLLATE DATABASE_DEFAULT,
	REPLACE(f.delete_referential_action_desc,'_',' ') COLLATE DATABASE_DEFAULT,'','',
	CASE WHEN f.is_disabled=0 THEN 1 ELSE 0 END,CASE WHEN f.is_not_trusted=0 THEN 1 ELSE 0 END,CONVERT(bit,0)
	FROM t JOIN sys.foreign_keys f ON f.parent_object_id=t.object_id
	JOIN sys.foreign_key_columns k ON k.constraint_object_id=f.object_id
	JOIN sys.columns c ON c.object_id=t.object_id AND c.column_id=k.parent_column_id
	JOIN sys.tables rt ON rt.object_id=f.referenced_object_id JOIN sys.schemas rs ON rs.schema_id=rt.schema_id
	JOIN sys.columns rc ON rc.object_id=rt.object_id AND rc.column_id=k.referenced_column_id
	UNION ALL SELECT ck.name,'check',0,'',CONVERT(bit,0),'','','','','',ck.definition COLLATE DATABASE_DEFAULT,'',
	CASE WHEN ck.is_disabled=0 THEN 1 ELSE 0 END,CASE WHEN ck.is_not_trusted=0 THEN 1 ELSE 0 END,CONVERT(bit,0)
	FROM t JOIN sys.check_constraints ck ON ck.parent_object_id=t.object_id ORDER BY kind,name,ordinal`,
	blockers: `WITH t AS (SELECT t.* FROM sys.tables t JOIN sys.schemas s ON s.schema_id=t.schema_id
	WHERE s.name=@p1 AND t.name=@p2)
	SELECT '' AS object,'non_plain_table' AS reason FROM t WHERE temporal_type<>0 OR is_filetable=1 OR is_memory_optimized=1
	UNION ALL SELECT tr.name,'trigger_requires_adapter' FROM t JOIN sys.triggers tr ON tr.parent_id=t.object_id
	UNION ALL SELECT p.name,'security_policy_requires_adapter' FROM t JOIN sys.security_predicates sp ON sp.target_object_id=t.object_id
	JOIN sys.security_policies p ON p.object_id=sp.object_id
	UNION ALL SELECT c.name,'column_features_require_adapter' FROM t JOIN sys.columns c ON c.object_id=t.object_id
	WHERE c.user_type_id<>c.system_type_id OR c.is_hidden=1 OR c.is_sparse=1 OR c.encryption_type IS NOT NULL
	OR c.is_masked=1 OR c.is_filestream=1
	UNION ALL SELECT i.name,'identity_replication_requires_adapter' FROM t JOIN sys.identity_columns i ON i.object_id=t.object_id
	WHERE i.is_not_for_replication=1
	UNION ALL SELECT f.name,'constraint_replication_requires_adapter' FROM t JOIN sys.foreign_keys f ON f.parent_object_id=t.object_id
	WHERE f.is_not_for_replication=1
	UNION ALL SELECT c.name,'constraint_replication_requires_adapter' FROM t JOIN sys.check_constraints c ON c.parent_object_id=t.object_id
	WHERE c.is_not_for_replication=1
	UNION ALL SELECT i.name,'index_features_require_adapter' FROM t JOIN sys.indexes i ON i.object_id=t.object_id
	WHERE i.index_id>0 AND (i.type NOT IN (1,2) OR EXISTS (SELECT 1 FROM sys.index_columns k WHERE k.object_id=i.object_id
	AND k.index_id=i.index_id AND (k.is_included_column=1 OR k.partition_ordinal>0))) ORDER BY 1,2`,
}

const freshMySQLStats = "SET SESSION information_schema_stats_expiry = 0"

var mysqlCatalogQueries = catalogQueries{
	minimumMajor: 8,
	settingNames: []string{"sql_mode", "collation_database", "charset_database", "lower_case_table_names", "time_zone", "foreign_key_checks", "auto_increment_increment", "auto_increment_offset"},
	environment: `SELECT @@version,CONCAT('[',@@sql_mode,']'),@@collation_database,@@character_set_database,
	CAST(@@lower_case_table_names AS CHAR),@@session.time_zone,CAST(@@session.foreign_key_checks AS CHAR),
	CAST(@@session.auto_increment_increment AS CHAR),CAST(@@session.auto_increment_offset AS CHAR)`,
	tables: `SELECT TABLE_NAME FROM information_schema.TABLES WHERE BINARY TABLE_SCHEMA=BINARY ? AND TABLE_TYPE='BASE TABLE' ORDER BY TABLE_NAME`,
	columns: `SELECT COLUMN_NAME,ORDINAL_POSITION,COLUMN_TYPE,CHARACTER_MAXIMUM_LENGTH,NUMERIC_PRECISION,NUMERIC_SCALE,DATETIME_PRECISION,
	IS_NULLABLE='YES',LOWER(COLUMN_TYPE) LIKE '% unsigned%',
	CASE WHEN COLUMN_DEFAULT IS NULL OR EXTRA LIKE '%DEFAULT_GENERATED%' OR DATA_TYPE IN ('tinyint','smallint','mediumint','int','bigint','decimal')
	THEN COLUMN_DEFAULT ELSE QUOTE(COLUMN_DEFAULT) END,COALESCE(COLLATION_NAME,''),
	COALESCE(GENERATION_EXPRESSION,''),EXTRA LIKE '%STORED GENERATED%',
	CASE WHEN EXTRA LIKE '%auto_increment%' THEN 'by_default' END,
	CASE WHEN EXTRA LIKE '%auto_increment%' AND @@session.auto_increment_offset=1 AND
	@@session.information_schema_stats_expiry=0 AND EXISTS (SELECT 1 FROM information_schema.TABLES t
	WHERE BINARY t.TABLE_SCHEMA=BINARY c.TABLE_SCHEMA AND BINARY t.TABLE_NAME=BINARY c.TABLE_NAME AND t.ENGINE='InnoDB' AND COALESCE(t.AUTO_INCREMENT,1)=1) THEN '1' END,
	CASE WHEN EXTRA LIKE '%auto_increment%' THEN CAST(@@session.auto_increment_increment AS CHAR) END,NULL,NULL,NULL,0,
	LOWER(EXTRA) LIKE '%on update%'
	FROM information_schema.COLUMNS c WHERE BINARY TABLE_SCHEMA=BINARY ? AND BINARY TABLE_NAME=BINARY ? ORDER BY ORDINAL_POSITION`,
	objects: `WITH scope AS (SELECT ? AS schema_name,? AS table_name), object_constraints AS (
	SELECT tc.CONSTRAINT_NAME AS name,
	CASE tc.CONSTRAINT_TYPE WHEN 'PRIMARY KEY' THEN 'primary' WHEN 'UNIQUE' THEN 'unique'
	WHEN 'FOREIGN KEY' THEN 'foreign' WHEN 'CHECK' THEN 'check' ELSE 'other' END AS kind,
	COALESCE(k.ORDINAL_POSITION,0) AS ordinal,COALESCE(k.COLUMN_NAME,'') AS col,0 AS descending,
	COALESCE(k.REFERENCED_TABLE_SCHEMA,'') AS ref_schema,COALESCE(k.REFERENCED_TABLE_NAME,'') AS ref_table,
	COALESCE(k.REFERENCED_COLUMN_NAME,'') AS ref_col,COALESCE(rc.UPDATE_RULE,'') AS on_update,COALESCE(rc.DELETE_RULE,'') AS on_delete,
	COALESCE(cc.CHECK_CLAUSE,'') AS definition,'' AS predicate,tc.ENFORCED='YES' AS enabled,tc.ENFORCED='YES' AS trusted,0 AS deferred
	FROM scope s JOIN information_schema.TABLE_CONSTRAINTS tc ON BINARY tc.TABLE_SCHEMA=BINARY s.schema_name AND BINARY tc.TABLE_NAME=BINARY s.table_name
	LEFT JOIN information_schema.KEY_COLUMN_USAGE k ON k.CONSTRAINT_SCHEMA=tc.CONSTRAINT_SCHEMA AND k.CONSTRAINT_NAME=tc.CONSTRAINT_NAME AND k.TABLE_NAME=tc.TABLE_NAME
	LEFT JOIN information_schema.REFERENTIAL_CONSTRAINTS rc ON rc.CONSTRAINT_SCHEMA=tc.CONSTRAINT_SCHEMA AND rc.CONSTRAINT_NAME=tc.CONSTRAINT_NAME AND rc.TABLE_NAME=tc.TABLE_NAME
	LEFT JOIN information_schema.CHECK_CONSTRAINTS cc ON cc.CONSTRAINT_SCHEMA=tc.CONSTRAINT_SCHEMA AND cc.CONSTRAINT_NAME=tc.CONSTRAINT_NAME AND tc.CONSTRAINT_TYPE='CHECK'
	), key_indexes (name,kind,ordinal,col,descending,ref_schema,ref_table,ref_col,on_update,on_delete,definition,predicate,enabled,trusted,deferred) AS (
	SELECT i.INDEX_NAME,'index',i.SEQ_IN_INDEX,COALESCE(i.COLUMN_NAME,''),COALESCE(i.COLLATION='D',0),'','','','','',i.INDEX_TYPE,
	COALESCE(i.EXPRESSION,''),i.IS_VISIBLE='YES',1,0
	FROM scope s JOIN information_schema.STATISTICS i ON BINARY i.TABLE_SCHEMA=BINARY s.schema_name AND BINARY i.TABLE_NAME=BINARY s.table_name
	WHERE i.NON_UNIQUE=1
	) SELECT * FROM object_constraints UNION ALL SELECT * FROM key_indexes ORDER BY kind,name,ordinal`,
	blockers: `WITH scope AS (SELECT ? AS schema_name,? AS table_name)
	SELECT '' AS object,'non_plain_table' AS reason FROM scope s JOIN information_schema.TABLES t
	ON BINARY t.TABLE_SCHEMA=BINARY s.schema_name AND BINARY t.TABLE_NAME=BINARY s.table_name WHERE COALESCE(t.ENGINE,'')<>'InnoDB'
	UNION ALL SELECT tr.TRIGGER_NAME,'trigger_requires_adapter' FROM scope s JOIN information_schema.TRIGGERS tr
	ON BINARY tr.EVENT_OBJECT_SCHEMA=BINARY s.schema_name AND BINARY tr.EVENT_OBJECT_TABLE=BINARY s.table_name
	UNION ALL SELECT c.COLUMN_NAME,'column_features_require_adapter' FROM scope s JOIN information_schema.COLUMNS c
	ON BINARY c.TABLE_SCHEMA=BINARY s.schema_name AND BINARY c.TABLE_NAME=BINARY s.table_name
	WHERE c.EXTRA LIKE '%INVISIBLE%' OR (LOWER(c.EXTRA) LIKE '%on update%' AND
	LOWER(c.EXTRA) <> CONCAT('default_generated on update current_timestamp',
	IF(c.DATETIME_PRECISION=0,'',CONCAT('(',c.DATETIME_PRECISION,')'))))
	UNION ALL SELECT i.INDEX_NAME,'index_features_require_adapter' FROM scope s JOIN information_schema.STATISTICS i
	ON BINARY i.TABLE_SCHEMA=BINARY s.schema_name AND BINARY i.TABLE_NAME=BINARY s.table_name
	WHERE i.SUB_PART IS NOT NULL OR i.INDEX_TYPE<>'BTREE' OR i.EXPRESSION IS NOT NULL OR i.IS_VISIBLE<>'YES'
	ORDER BY 1,2`,
}
