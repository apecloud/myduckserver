package catalog

type InternalView struct {
	Schema string
	Name   string
	DDL    string
}

func (v *InternalView) QualifiedName() string {
	return v.Schema + "." + v.Name
}

var InternalViews = []InternalView{
	{
		Schema: "__sys__",
		Name:   "pg_stat_user_tables",
		DDL: `SELECT
    t.table_schema || '.' || t.table_name AS relid, -- Create a unique ID for the table
    t.table_schema AS schemaname,                  -- Schema name
    t.table_name AS relname,                       -- Table name
    0 AS seq_scan,                                 -- Default to 0 (DuckDB doesn't track this)
    NULL AS last_seq_scan,                         -- Placeholder (DuckDB doesn't track this)
    0 AS seq_tup_read,                             -- Default to 0
    0 AS idx_scan,                                 -- Default to 0
    NULL AS last_idx_scan,                         -- Placeholder
    0 AS idx_tup_fetch,                            -- Default to 0
    0 AS n_tup_ins,                                -- Default to 0 (inserted tuples not tracked)
    0 AS n_tup_upd,                                -- Default to 0 (updated tuples not tracked)
    0 AS n_tup_del,                                -- Default to 0 (deleted tuples not tracked)
    0 AS n_tup_hot_upd,                            -- Default to 0 (HOT updates not tracked)
    0 AS n_tup_newpage_upd,                        -- Default to 0 (new page updates not tracked)
    0 AS n_live_tup,                               -- Default to 0 (live tuples not tracked)
    0 AS n_dead_tup,                               -- Default to 0 (dead tuples not tracked)
    0 AS n_mod_since_analyze,                      -- Default to 0
    0 AS n_ins_since_vacuum,                       -- Default to 0
    NULL AS last_vacuum,                           -- Placeholder
    NULL AS last_autovacuum,                       -- Placeholder
    NULL AS last_analyze,                          -- Placeholder
    NULL AS last_autoanalyze,                      -- Placeholder
    0 AS vacuum_count,                             -- Default to 0
    0 AS autovacuum_count,                         -- Default to 0
    0 AS analyze_count,                            -- Default to 0
    0 AS autoanalyze_count                         -- Default to 0
FROM
    information_schema.tables t
WHERE
    t.table_type = 'BASE TABLE'; -- Include only base tables (not views)`,
	},
	{
		Schema: "__sys__",
		Name:   "pg_namespace",
		// Keep seeded OIDs for the PG system schemas and for live user schemas.
		// Sample namespaces from the original catalog dump may not exist locally.
		DDL: `WITH live AS (
    SELECT DISTINCT schema_name FROM information_schema.schemata
    WHERE (catalog_name = current_database() OR catalog_name NOT IN ('system', 'temp', 'memory'))
      AND schema_name NOT IN ('__sys__', 'mysql', 'performance_schema', 'main')
)
SELECT oid, nspname, nspowner, nspacl FROM __sys__.pg_namespace_catalog
WHERE nspname IN ('pg_catalog', 'information_schema', 'pg_toast') OR nspname IN (SELECT schema_name FROM live)
UNION ALL
SELECT (200000 + (hash(s.schema_name)::UBIGINT % 800000000))::BIGINT AS oid,
    s.schema_name AS nspname, 10::BIGINT AS nspowner, CAST(NULL AS VARCHAR) AS nspacl
FROM live s WHERE s.schema_name NOT IN (SELECT nspname FROM __sys__.pg_namespace_catalog)`,
	},
	{
		Schema: "__sys__",
		Name:   "pg_constraint",
		// DuckDB stores zero-based source column indexes and target column names.
		// A foreign key's conindid identifies the *referenced* unique index.
		DDL: `WITH keys AS (
    SELECT *, (300000 + hash(database_name, schema_name, table_name, constraint_name) % 800000000)::BIGINT AS oid
    FROM duckdb_constraints()
), referenced_keys AS (
    SELECT *, list_transform(constraint_column_names, lambda col: lower(col)) AS target_cols
    FROM keys WHERE constraint_type IN ('PRIMARY KEY','UNIQUE')
    QUALIFY row_number() OVER (PARTITION BY table_oid, target_cols ORDER BY constraint_type, oid) = 1
), columns AS (
    SELECT database_name, schema_name, table_name, list(lower(column_name) ORDER BY column_index) AS names
    FROM duckdb_columns() GROUP BY ALL
)
SELECT c.oid, c.constraint_name AS conname, n.oid AS connamespace,
    CASE c.constraint_type WHEN 'PRIMARY KEY' THEN 'p' WHEN 'UNIQUE' THEN 'u'
        WHEN 'FOREIGN KEY' THEN 'f' WHEN 'CHECK' THEN 'c' ELSE 'x' END AS contype,
    false AS condeferrable, false AS condeferred, true AS convalidated,
    c.table_oid AS conrelid, 0 AS contypid,
    CASE WHEN c.constraint_type IN ('PRIMARY KEY','UNIQUE') THEN c.oid ELSE coalesce(pk.oid, 0) END AS conindid,
    0 AS conparentid, coalesce(pk.table_oid, 0) AS confrelid,
    CASE WHEN pk.oid IS NOT NULL THEN 'a' END AS confupdtype,
    CASE WHEN pk.oid IS NOT NULL THEN 'a' END AS confdeltype,
    CASE WHEN pk.oid IS NOT NULL THEN 's' END AS confmatchtype,
    true AS conislocal, 0 AS coninhcount, false AS connoinherit,
    list_transform(c.constraint_column_indexes, lambda x: (x+1)::SMALLINT) AS conkey,
    CASE WHEN pk.oid IS NOT NULL THEN
        list_transform(c.referenced_column_names, lambda col: list_position(cols.names, lower(col))::SMALLINT) END AS confkey,
    NULL AS conpfeqop, NULL AS conppeqop, NULL AS conffeqop, NULL AS conexclop,
    c.expression AS conbin, c.constraint_text AS definition, c.constraint_column_names AS key_names,
    pk.schema_name AS referenced_schema, pk.table_name AS referenced_table, pk.constraint_column_names AS referenced_key_names
FROM keys c JOIN __sys__.pg_namespace n ON n.nspname = c.schema_name
LEFT JOIN referenced_keys pk ON pk.database_oid = c.database_oid AND pk.schema_oid = c.schema_oid
    AND lower(pk.table_name) = lower(c.referenced_table)
    AND pk.target_cols = list_transform(c.referenced_column_names, lambda col: lower(col))
LEFT JOIN columns cols ON cols.database_name = pk.database_name AND cols.schema_name = pk.schema_name
    AND cols.table_name = pk.table_name`,
	},
	{
		Schema: "__sys__",
		Name:   "pg_index",
		DDL: `WITH indexes AS (
    SELECT c.conindid AS indexrelid, c.conrelid AS indrelid, c.conname AS index_name,
        true AS indisunique, c.contype = 'p' AS indisprimary, c.conkey AS indkey,
        c.key_names AS terms
    FROM __sys__.pg_constraint c WHERE c.contype IN ('p','u')
    UNION ALL
    SELECT i.index_oid, i.table_oid, i.index_name, i.is_unique, i.is_primary,
        list_transform(i.expressions::VARCHAR[], lambda term:
            coalesce(list_position(cols.names, lower(CASE WHEN starts_with(term, '"') AND ends_with(term, '"')
                THEN replace(term[2:-2], '""', '"') ELSE term END)), 0)::SMALLINT),
        i.expressions::VARCHAR[]
    FROM duckdb_indexes() i
    JOIN (SELECT database_oid, table_oid, list(lower(column_name) ORDER BY column_index) AS names
          FROM duckdb_columns() GROUP BY ALL) cols USING (database_oid, table_oid)
)
SELECT *, len(indkey)::SMALLINT AS indnatts, len(indkey)::SMALLINT AS indnkeyatts,
    false AS indisclustered, true AS indisvalid, false AS indnullsnotdistinct,
    list_transform(indkey, lambda k: 0) AS indclass,
    list_transform(indkey, lambda k: 0) AS indoption, []::BIGINT[] AS indcollation,
    NULL::VARCHAR AS indexprs, NULL::VARCHAR AS indpred
FROM indexes`,
	},
	{
		Schema: "__sys__",
		Name:   "pg_attrdef",
		DDL: `SELECT (hash(table_oid, column_index) % 2147483647)::BIGINT AS oid,
    table_oid AS adrelid, column_index::SMALLINT AS adnum, column_default AS adbin
FROM duckdb_columns() WHERE column_default IS NOT NULL`,
	},
	{
		Schema: "__sys__",
		Name:   "pg_opclass",
		// DuckDB has no user-selectable PostgreSQL operator classes.
		DDL: `SELECT NULL::BIGINT AS oid, NULL::VARCHAR AS opcname, false AS opcdefault WHERE false`,
	},
	{
		Schema: "__sys__",
		Name:   "pg_collation",
		DDL: `SELECT c.*, n.oid AS collnamespace FROM pg_catalog.pg_collation c
CROSS JOIN __sys__.pg_namespace n WHERE n.nspname = 'pg_catalog'`,
	},
	{
		Schema: "__sys__",
		Name:   "pg_settings",
		DDL: `SELECT * FROM pg_catalog.pg_settings WHERE name <> 'max_index_keys'
UNION ALL BY NAME SELECT 'max_index_keys' AS name, '32' AS setting, 'integer' AS vartype`,
	},
	{
		Schema: "__sys__",
		Name:   "pg_class",
		// Keep the seeded PostgreSQL catalog dump and append live user tables and
		// views so Metabase/JDBC schema sync can join pg_class to pg_namespace.
		DDL: `SELECT * FROM __sys__.pg_class_catalog
UNION ALL
SELECT
    live.oid,
    live.relname,
    live.relnamespace,
    live.reltype,
    live.reloftype,
    live.relowner,
    live.relam,
    live.relfilenode,
    live.reltablespace,
    live.relpages,
    live.reltuples,
    live.relallvisible,
    live.reltoastrelid,
    live.relhasindex,
    live.relisshared,
    live.relpersistence,
    live.relkind,
    live.relnatts,
    live.relchecks,
    live.relhasrules,
    live.relhastriggers,
    live.relhassubclass,
    live.relrowsecurity,
    live.relforcerowsecurity,
    live.relispopulated,
    live.relreplident,
    live.relispartition,
    live.relrewrite,
    live.relfrozenxid,
    live.relminmxid,
    live.relacl,
    live.reloptions,
    live.relpartbound
FROM (
    SELECT
        t.table_oid::BIGINT AS oid,
        t.table_name::VARCHAR AS relname,
        n.oid AS relnamespace,
        0::BIGINT AS reltype,
        0::BIGINT AS reloftype,
        10::BIGINT AS relowner,
        0::BIGINT AS relam,
        0::BIGINT AS relfilenode,
        0::BIGINT AS reltablespace,
        0::INTEGER AS relpages,
        0::FLOAT AS reltuples,
        0::INTEGER AS relallvisible,
        0::BIGINT AS reltoastrelid,
        (t.has_primary_key OR t.index_count > 0) AS relhasindex,
        false AS relisshared,
        'p' AS relpersistence,
        'r' AS relkind,
        t.column_count::SMALLINT AS relnatts,
        t.check_constraint_count::SMALLINT AS relchecks,
        false AS relhasrules,
        false AS relhastriggers,
        false AS relhassubclass,
        false AS relrowsecurity,
        false AS relforcerowsecurity,
        true AS relispopulated,
        'n' AS relreplident,
        false AS relispartition,
        0::BIGINT AS relrewrite,
        0::BIGINT AS relfrozenxid,
        0::BIGINT AS relminmxid,
        CAST(NULL AS VARCHAR) AS relacl,
        CAST(NULL AS VARCHAR) AS reloptions,
        CAST(NULL AS VARCHAR) AS relpartbound,
        ROW_NUMBER() OVER (
            PARTITION BY t.schema_name, t.table_name
            ORDER BY CASE t.database_name WHEN 'myduck' THEN 0 ELSE 1 END, t.database_name
        ) AS rn
    FROM duckdb_tables() t
    INNER JOIN __sys__.pg_namespace n ON n.nspname = t.schema_name
    WHERE NOT t.internal
      AND NOT t.temporary
      AND t.database_name NOT IN ('system', 'temp', 'memory')
      AND t.schema_name NOT IN ('__sys__', 'mysql', 'performance_schema', 'main', 'pg_catalog', 'information_schema', 'pg_toast')
    UNION ALL
    SELECT
        v.view_oid::BIGINT AS oid,
        v.view_name::VARCHAR AS relname,
        n.oid AS relnamespace,
        0::BIGINT AS reltype,
        0::BIGINT AS reloftype,
        10::BIGINT AS relowner,
        0::BIGINT AS relam,
        0::BIGINT AS relfilenode,
        0::BIGINT AS reltablespace,
        0::INTEGER AS relpages,
        0::FLOAT AS reltuples,
        0::INTEGER AS relallvisible,
        0::BIGINT AS reltoastrelid,
        false AS relhasindex,
        false AS relisshared,
        'p' AS relpersistence,
        'v' AS relkind,
        v.column_count::SMALLINT AS relnatts,
        0::SMALLINT AS relchecks,
        false AS relhasrules,
        false AS relhastriggers,
        false AS relhassubclass,
        false AS relrowsecurity,
        false AS relforcerowsecurity,
        true AS relispopulated,
        'n' AS relreplident,
        false AS relispartition,
        0::BIGINT AS relrewrite,
        0::BIGINT AS relfrozenxid,
        0::BIGINT AS relminmxid,
        CAST(NULL AS VARCHAR) AS relacl,
        CAST(NULL AS VARCHAR) AS reloptions,
        CAST(NULL AS VARCHAR) AS relpartbound,
        ROW_NUMBER() OVER (
            PARTITION BY v.schema_name, v.view_name
            ORDER BY CASE v.database_name WHEN 'myduck' THEN 0 ELSE 1 END, v.database_name
        ) AS rn
    FROM duckdb_views() v
    INNER JOIN __sys__.pg_namespace n ON n.nspname = v.schema_name
    WHERE NOT v.internal
      AND NOT v.temporary
      AND v.database_name NOT IN ('system', 'temp', 'memory')
      AND v.schema_name NOT IN ('__sys__', 'mysql', 'performance_schema', 'main', 'pg_catalog', 'information_schema', 'pg_toast')
    UNION ALL
    SELECT
        i.indexrelid AS oid,
        i.index_name AS relname,
        n.oid AS relnamespace,
        0::BIGINT AS reltype,
        0::BIGINT AS reloftype,
        10::BIGINT AS relowner,
        0::BIGINT AS relam,
        0::BIGINT AS relfilenode,
        0::BIGINT AS reltablespace,
        0::INTEGER AS relpages,
        0::FLOAT AS reltuples,
        0::INTEGER AS relallvisible,
        0::BIGINT AS reltoastrelid,
        false AS relhasindex,
        false AS relisshared,
        'p' AS relpersistence,
        'i' AS relkind,
        i.indnatts AS relnatts,
        0::SMALLINT AS relchecks,
        false AS relhasrules,
        false AS relhastriggers,
        false AS relhassubclass,
        false AS relrowsecurity,
        false AS relforcerowsecurity,
        true AS relispopulated,
        'n' AS relreplident,
        false AS relispartition,
        0::BIGINT AS relrewrite,
        0::BIGINT AS relfrozenxid,
        0::BIGINT AS relminmxid,
        CAST(NULL AS VARCHAR) AS relacl,
        CAST(NULL AS VARCHAR) AS reloptions,
        CAST(NULL AS VARCHAR) AS relpartbound,
        ROW_NUMBER() OVER (
            PARTITION BY t.schema_name, i.index_name
            ORDER BY CASE t.database_name WHEN 'myduck' THEN 0 ELSE 1 END, t.database_name
        ) AS rn
    FROM __sys__.pg_index i
    JOIN duckdb_tables() t ON t.table_oid = i.indrelid
    JOIN __sys__.pg_namespace n ON n.nspname = t.schema_name
    WHERE NOT t.internal AND NOT t.temporary
      AND t.schema_name NOT IN ('__sys__', 'mysql', 'performance_schema', 'main', 'pg_catalog', 'information_schema', 'pg_toast')
) live
WHERE live.rn = 1`,
	},
	{
		Schema: "__sys__",
		Name:   "pg_attribute",
		// Live columns for user tables so JDBC getPrimaryKeys can join
		// pg_class.oid to attrelid. Seeded dumps do not contain app tables.
		DDL: `SELECT c.table_oid AS attrelid, c.column_name AS attname,
    CASE WHEN c.data_type LIKE 'DECIMAL(%)' THEN 1700 ELSE
      CASE c.data_type WHEN 'INTEGER' THEN 23 WHEN 'BIGINT' THEN 20 WHEN 'SMALLINT' THEN 21
        WHEN 'BOOLEAN' THEN 16 WHEN 'VARCHAR' THEN 1043 WHEN 'DATE' THEN 1082
        WHEN 'TIMESTAMP' THEN 1114 WHEN 'TIMESTAMP WITH TIME ZONE' THEN 1184
        WHEN 'DOUBLE' THEN 701 WHEN 'FLOAT' THEN 700 WHEN 'BLOB' THEN 17 WHEN 'JSON' THEN 114
        ELSE 25 END END::BIGINT AS atttypid,
    -1 AS attstattarget,
    CASE c.data_type WHEN 'INTEGER' THEN 4 WHEN 'BIGINT' THEN 8 WHEN 'SMALLINT' THEN 2
        WHEN 'BOOLEAN' THEN 1 WHEN 'DATE' THEN 4 WHEN 'TIMESTAMP' THEN 8
        WHEN 'TIMESTAMP WITH TIME ZONE' THEN 8 WHEN 'DOUBLE' THEN 8 WHEN 'FLOAT' THEN 4 ELSE -1 END::SMALLINT AS attlen,
    c.column_index::SMALLINT AS attnum, 0 AS attndims, -1 AS attcacheoff,
    CASE WHEN c.data_type LIKE 'DECIMAL(%)' THEN ((c.numeric_precision << 16) | c.numeric_scale) + 4
        ELSE -1 END AS atttypmod,
    true AS attbyval, 'i' AS attalign, 'p' AS attstorage, '' AS attcompression,
    NOT c.is_nullable AS attnotnull, c.column_default IS NOT NULL AS atthasdef, false AS atthasmissing,
    '' AS attidentity, '' AS attgenerated, false AS attisdropped, true AS attislocal,
    0 AS attinhcount, 0 AS attcollation, NULL::VARCHAR AS attacl, NULL::VARCHAR AS attoptions,
    NULL::VARCHAR AS attfdwoptions
FROM duckdb_columns() c
WHERE NOT c.internal AND c.database_name NOT IN ('system','temp','memory')
  AND c.schema_name NOT IN ('__sys__','mysql','performance_schema','main','pg_catalog','information_schema','pg_toast')
QUALIFY dense_rank() OVER (PARTITION BY c.schema_name, c.table_name
    ORDER BY CASE c.database_name WHEN 'myduck' THEN 0 ELSE 1 END, c.database_name) = 1`,
	},
}
