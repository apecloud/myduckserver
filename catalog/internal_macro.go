package catalog

import "strings"

type MacroDefinition struct {
	Params []string
	DDL    string
}

var (
	SchemaNameSYS           string = "__sys__"
	MacroNameMyListContains string = "my_list_contains"

	MacroNameMySplitListStr string = "my_split_list_str"

	MacroNameMyCRC32 string = "mysql_crc32"
)

type InternalMacro struct {
	Schema       string
	Name         string
	IsTableMacro bool
	// A macro can be overloaded with multiple definitions, each with a different set of parameters.
	// https://duckdb.org/docs/sql/statements/create_macro.html#overloading
	Definitions []MacroDefinition
}

func (v *InternalMacro) QualifiedName() string {
	if strings.EqualFold(v.Schema, "pg_catalog") || strings.EqualFold(v.Schema, "information_schema") {
		return "__sys__." + v.Name
	}
	return v.Schema + "." + v.Name
}

func (v *InternalMacro) LogicalName() string {
	return v.Schema + "." + v.Name
}

var InternalMacros = []InternalMacro{
	{
		Schema: SchemaNameSYS,
		Name:   "mysql_bytes",
		Definitions: []MacroDefinition{{
			Params: []string{"v"},
			DDL: `if(typeof(v) = 'BLOB' OR (typeof(v) = 'VARIANT' AND variant_typeof(cast(v AS VARIANT)) = 'BLOB'),
				cast(v AS BLOB), encode(cast(v AS VARCHAR)))`,
		}},
	},
	{
		Schema: SchemaNameSYS,
		Name:   "mysql_trim_result",
		Definitions: []MacroDefinition{{
			Params: []string{"trimmed", "v"},
			// In the type argument of cast_to_type, v || v binds to BLOB for
			// two BLOB operands and VARCHAR for other non-NULL scalar types.
			DDL: `cast_to_type(if(typeof(v) = 'BLOB', cast(trimmed AS VARIANT), cast(decode(trimmed) AS VARIANT)),
				coalesce(v || v, ''))`,
		}},
	},
	{
		Schema: SchemaNameSYS,
		Name:   "mysql_trim",
		Definitions: []MacroDefinition{{
			Params: []string{"v", "rem", "pattern"},
			// The pattern is anchored at whole-byte boundaries. A text source
			// requires a valid UTF-8 removal string; a binary source accepts any bytes.
			DDL: `__sys__.mysql_trim_result(from_hex(regexp_replace(
				hex(__sys__.mysql_bytes(v)),
				format(pattern, if(typeof(v) = 'BLOB', hex(__sys__.mysql_bytes(rem)),
					hex(decode(__sys__.mysql_bytes(rem))))), '', 'g')), v)`,
		}},
	},
	{
		Schema: SchemaNameSYS,
		Name:   "mysql_char_hex",
		Definitions: []MacroDefinition{{
			Params: []string{"n"},
			// CHAR emits each integer as one to four big-endian bytes.
			DDL: `hex(from_hex(hex(cast(n AS BIGINT) & 4294967295)))`,
		}},
	},
	{
		Schema: SchemaNameSYS,
		Name:   "mysql_decode_utf8",
		Definitions: []MacroDefinition{{
			Params: []string{"bytes"},
			// Evaluate the input once. TRY on the element also accepts inputs
			// produced by a scalar subquery or a volatile expression.
			DDL: `list_transform([bytes], b -> try(decode(b)))[1]`,
		}},
	},
	{
		Schema: SchemaNameSYS,
		Name:   "mysql_number",
		Definitions: []MacroDefinition{{
			Params: []string{"v"},
			DDL: `coalesce(try_cast(v AS DOUBLE),
				try_cast(regexp_extract(decode(__sys__.mysql_bytes(v), 'replace'), '^[[:space:]]*[+-]?(?:[0-9]+(?:\.[0-9]*)?|\.[0-9]+)(?:[eE][+-]?[0-9]+)?') AS DOUBLE),
				if(v IS NULL, NULL, 0))`,
		}},
	},
	{
		Schema: SchemaNameSYS,
		Name:   "mysql_field",
		Definitions: []MacroDefinition{{
			Params: []string{"needle", "items", "arg_types"},
			// MySQL chooses one comparison mode for the whole expression, even on
			// rows where a typed column is NULL. Untyped NULL literals are neutral.
			// Bind the inputs once outside the lambda so scalar subqueries and
			// volatile values can be compared more than once without rerunning them.
			DDL: `list_transform([{'needle': needle, 'items': items, 'types': arg_types}], args -> coalesce(CASE
				WHEN args['needle'] IS NULL THEN 0
				WHEN list_has_all(['VARCHAR', typeof(NULL)], args['types'])
				THEN list_position(list_transform(args['items'], v -> lower(cast(v AS VARCHAR))), lower(cast(args['needle'] AS VARCHAR)))
				WHEN list_has_all(['VARCHAR', 'BLOB', typeof(NULL)], args['types'])
				THEN list_position(list_transform(args['items'], v -> __sys__.mysql_bytes(v)), __sys__.mysql_bytes(args['needle']))
				WHEN NOT list_has_any(['VARCHAR', 'BLOB'], args['types'])
				THEN list_position(list_transform(args['items'], v -> v = args['needle']), true)
				ELSE list_position(list_transform(args['items'], v -> __sys__.mysql_number(v)), __sys__.mysql_number(args['needle']))
			END, 0))[1]`,
		}},
	},
	{
		Schema:       "information_schema",
		Name:         "_pg_expandarray",
		IsTableMacro: true,
		Definitions: []MacroDefinition{
			{
				Params: []string{"a"},
				// DuckDB 1.5 packs generate_series() as a list inside STRUCT_PACK,
				// so KEY_SEQ became BIGINT[] and Metabase JDBC
				// `KEY_SEQ <= KEY_COUNT` failed. Unnest both sides so n is scalar.
				DDL: `SELECT STRUCT_PACK(
    x := unnest(a),
    n := unnest(generate_series(1, CAST(len(a) AS BIGINT)))
) AS item`,
			},
		},
	},
	{
		Schema: "pg_catalog",
		Name:   "format_type",
		// pg_attribute and the seeded pg_type use PostgreSQL, not DuckDB, type OIDs.
		Definitions: []MacroDefinition{{Params: []string{"type_oid", "typmod"}, DDL: `CASE type_oid
    WHEN 16 THEN 'boolean' WHEN 17 THEN 'bytea' WHEN 20 THEN 'bigint' WHEN 21 THEN 'smallint'
    WHEN 23 THEN 'integer' WHEN 25 THEN 'text' WHEN 700 THEN 'real' WHEN 701 THEN 'double precision'
    WHEN 1042 THEN 'character' || CASE WHEN typmod >= 4 THEN '(' || (typmod-4) || ')' ELSE '' END
    WHEN 1043 THEN 'character varying' || CASE WHEN typmod >= 4 THEN '(' || (typmod-4) || ')' ELSE '' END
    WHEN 1082 THEN 'date' WHEN 1114 THEN 'timestamp without time zone'
    WHEN 1184 THEN 'timestamp with time zone' WHEN 114 THEN 'json'
    WHEN 1700 THEN CASE WHEN typmod < 4 THEN 'numeric'
        ELSE 'numeric(' || ((typmod-4) >> 16) || ',' || ((typmod-4) & 65535) || ')' END
    ELSE (SELECT typname FROM (SELECT oid AS type_id, typname FROM __sys__.pg_type) t WHERE t.type_id = type_oid) END`}},
	},
	{
		Schema: "pg_catalog",
		Name:   "pg_table_is_visible",
		// Without an explicit schema SQLAlchemy asks which relation of each
		// name would be resolved on the current connection's search path.
		Definitions: []MacroDefinition{{Params: []string{"relation_oid"}, DDL: `(SELECT visible FROM (
    SELECT c.oid AS visibility_oid, list_contains(current_schemas(true), n.nspname) AND
        row_number() OVER (PARTITION BY c.relname ORDER BY list_position(current_schemas(true), n.nspname) NULLS LAST) = 1 AS visible
    FROM __sys__.pg_class c JOIN __sys__.pg_namespace n ON c.relnamespace = n.oid
) visibility WHERE visibility_oid = relation_oid)`}},
	},
	{
		Schema: "pg_catalog",
		Name:   "pg_get_serial_sequence",
		// A nextval default in DuckDB does not imply PG sequence ownership.
		Definitions: []MacroDefinition{{Params: []string{"relation_name", "column_name"}, DDL: "NULL::VARCHAR"}},
	},
	{
		Schema: SchemaNameSYS,
		Name:   "quote_ident",
		// PostgreSQL 16 quote_identifier quotes every keyword except UNRESERVED_KEYWORD
		// (src/include/parser/kwlist.h). DuckDB uses different keyword categories.
		Definitions: []MacroDefinition{{Params: []string{"ident"}, DDL: `CASE
    WHEN regexp_full_match(ident, '[a-z_][a-z0-9_]*') AND ident NOT IN (
        'all','analyse','analyze','and','any','array','as','asc','asymmetric','authorization','between','bigint',
        'binary','bit','boolean','both','case','cast','char','character','check','coalesce','collate','collation',
        'column','concurrently','constraint','create','cross','current_catalog','current_date','current_role',
        'current_schema','current_time','current_timestamp','current_user','dec','decimal','default','deferrable',
        'desc','distinct','do','else','end','except','exists','extract','false','fetch','float','for','foreign',
        'freeze','from','full','grant','greatest','group','grouping','having','ilike','in','initially','inner',
        'inout','int','integer','intersect','interval','into','is','isnull','join','json_array','json_arrayagg',
        'json_object','json_objectagg','lateral','leading','least','left','like','limit','localtime','localtimestamp',
        'national','natural','nchar','none','normalize','not','notnull','null','nullif','numeric','offset','on',
        'only','or','order','out','outer','overlaps','overlay','placing','position','precision','primary','real',
        'references','returning','right','row','select','session_user','setof','similar','smallint','some',
        'substring','symmetric','system_user','table','tablesample','then','time','timestamp','to','trailing',
        'treat','trim','true','union','unique','user','using','values','varchar','variadic','verbose','when',
        'where','window','with','xmlattributes','xmlconcat','xmlelement','xmlexists','xmlforest','xmlnamespaces',
        'xmlparse','xmlpi','xmlroot','xmlserialize','xmltable') THEN ident
    ELSE '"' || replace(ident, '"', '""') || '"' END`}},
	},
	{
		Schema: "pg_catalog",
		Name:   "pg_get_constraintdef",
		// DuckDB's constraint_text can be empty for self-references and can lose
		// identifier quoting. Reconstruct FKs from the ordered catalog keys.
		Definitions: []MacroDefinition{{Params: []string{"constraint_oid", "pretty_bool := false"}, DDL: `(
    SELECT CASE WHEN contype = 'f' THEN
        'FOREIGN KEY (' || array_to_string(list_transform(key_names, lambda col: __sys__.quote_ident(col)), ', ')
        || ') REFERENCES ' || CASE WHEN __sys__.pg_table_is_visible(confrelid) THEN ''
                                   ELSE __sys__.quote_ident(referenced_schema) || '.' END
        || __sys__.quote_ident(referenced_table) || '('
        || array_to_string(list_transform(referenced_key_names, lambda col: __sys__.quote_ident(col)), ', ') || ')'
        ELSE definition END
    FROM (SELECT oid AS definition_oid, contype, definition, confrelid, key_names,
                 referenced_schema, referenced_table, referenced_key_names FROM __sys__.pg_constraint) defs
    WHERE definition_oid = constraint_oid)`}},
	},
	{
		Schema:       "pg_catalog",
		Name:         "pg_get_indexdef",
		IsTableMacro: false,
		Definitions: []MacroDefinition{
			{
				Params: []string{"target_oid"},
				DDL:    `(SELECT sql FROM (SELECT index_oid AS def_oid, sql FROM duckdb_indexes()) defs WHERE def_oid = target_oid)`,
			},
			{
				Params: []string{"target_oid", "column_no", "pretty_bool"},
				DDL:    `(SELECT terms[column_no] FROM (SELECT indexrelid AS def_oid, terms FROM __sys__.pg_index) defs WHERE def_oid = target_oid)`,
			},
		},
	},
	{
		Schema:       "pg_catalog",
		Name:         "pg_get_expr",
		IsTableMacro: false,
		Definitions: []MacroDefinition{
			{
				Params: []string{"pg_node_tree", "relation_oid"},
				// Do nothing currently
				DDL: `pg_catalog.pg_get_expr(pg_node_tree, relation_oid)`,
			},
			{
				Params: []string{"pg_node_tree", "relation_oid", "pretty_bool"},
				// Do nothing currently
				DDL: `pg_catalog.pg_get_expr(pg_node_tree, relation_oid)`,
			},
		},
	},
	{
		Schema:       SchemaNameSYS,
		Name:         MacroNameMyListContains,
		IsTableMacro: false,
		Definitions: []MacroDefinition{
			{
				Params: []string{"l", "v"},
				DDL: `CASE
    WHEN typeof(l) = 'VARCHAR' THEN
        list_contains(regexp_split_to_array(l::VARCHAR, '[{},\s]+'), v::VARCHAR)
    ELSE
        list_contains(CAST(l AS VARCHAR[]), v::VARCHAR)
    END`,
			},
		},
	},
	{
		Schema:       SchemaNameSYS,
		Name:         MacroNameMySplitListStr,
		IsTableMacro: false,
		Definitions: []MacroDefinition{
			{
				Params: []string{"l"},
				DDL:    `regexp_split_to_array(l::VARCHAR, '[{},\s]+')`,
			},
		},
	},
	{
		Schema:       SchemaNameSYS,
		Name:         MacroNameMyCRC32,
		IsTableMacro: false,
		Definitions: []MacroDefinition{
			{
				Params: []string{"s"},
				DDL: `xor(
    list_reduce(
      list_prepend(
        4294967295,
        list_transform(
          range(1, length(CAST(s AS TEXT)) + 1),
          i -> ascii(substring(CAST(s AS TEXT), i, 1))
        )
      ),
      (crc, b) -> xor(
        crc // 256,
        [0,1996959894,3993919788,2567524794,124634137,1886057615,3915621685,2657392035,249268274,2044508324,3772115230,2547177864,162941995,2125561021,3887607047,2428444049,498536548,1789927666,4089016648,2227061214,450548861,1843258603,4107580753,2211677639,325883990,1684777152,4251122042,2321926636,335633487,1661365465,4195302755,2366115317,997073096,1281953886,3579855332,2724688242,1006888145,1258607687,3524101629,2768942443,901097722,1119000684,3686517206,2898065728,853044451,1172266101,3705015759,2882616665,651767980,1373503546,3369554304,3218104598,565507253,1454621731,3485111705,3099436303,671266974,1594198024,3322730930,2970347812,795835527,1483230225,3244367275,3060149565,1994146192,31158534,2563907772,4023717930,1907459465,112637215,2680153253,3904427059,2013776290,251722036,2517215374,3775830040,2137656763,141376813,2439277719,3865271297,1802195444,476864866,2238001368,4066508878,1812370925,453092731,2181625025,4111451223,1706088902,314042704,2344532202,4240017532,1658658271,366619977,2362670323,4224994405,1303535960,984961486,2747007092,3569037538,1256170817,1037604311,2765210733,3554079995,1131014506,879679996,2909243462,3663771856,1141124467,855842277,2852801631,3708648649,1342533948,654459306,3188396048,3373015174,1466479909,544179635,3110523913,3462522015,1591671054,702138776,2966460450,3352799412,1504918807,783551873,3082640443,3233442989,3988292384,2596254646,62317068,1957810842,3939845945,2647816111,81470997,1943803523,3814918930,2489596804,225274430,2053790376,3826175755,2466906013,167816743,2097651377,4027552580,2265490386,503444072,1762050814,4150417245,2154129355,426522225,1852507879,4275313526,2312317920,282753626,1742555852,4189708143,2394877945,397917763,1622183637,3604390888,2714866558,953729732,1340076626,3518719985,2797360999,1068828381,1219638859,3624741850,2936675148,906185462,1090812512,3747672003,2825379669,829329135,1181335161,3412177804,3160834842,628085408,1382605366,3423369109,3138078467,570562233,1426400815,3317316542,2998733608,733239954,1555261956,3268935591,3050360625,752459403,1541320221,2607071920,3965973030,1969922972,40735498,2617837225,3943577151,1913087877,83908371,2512341634,3803740692,2075208622,213261112,2463272603,3855990285,2094854071,198958881,2262029012,4057260610,1759359992,534414190,2176718541,4139329115,1873836001,414664567,2282248934,4279200368,1711684554,285281116,2405801727,4167216745,1634467795,376229701,2685067896,3608007406,1308918612,956543938,2808555105,3495958263,1231636301,1047427035,2932959818,3654703836,1088359270,936918000,2847714899,3736837829,1202900863,817233897,3183342108,3401237130,1404277552,615818150,3134207493,3453421203,1423857449,601450431,3009837614,3294710456,1567103746,711928724,3020668471,3272380065,1510334235,755167117][1 + (xor(crc, b) % 256)]
      )
    ),
    4294967295
  )`,
			},
		},
	},
}
