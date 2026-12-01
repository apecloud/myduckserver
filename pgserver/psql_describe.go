package pgserver

import (
	"encoding/csv"
	"regexp"
	"strings"

	"github.com/dolthub/go-mysql-server/sql"
)

// PG SET stores search_path on the logical session. USE and DuckDB settings
// change the physical connection's path. When the PG setting is at its default
// let the shared visibility macro resolve that physical path.
func (h *ConnectionHandler) psqlVisibility(oid string) (predicate string, explicit bool, err error) {
	setting, err := h.queryPGSetting("search_path")
	if err != nil {
		return "", false, err
	}
	variable, _, _ := sql.SystemVariables.GetGlobal("search_path")
	if setting == variable.GetDefault() {
		return "__sys__.pg_table_is_visible(" + oid + ")", false, nil
	}

	var paths []string
	hasCatalog := false
	if path := setting.(string); strings.TrimSpace(path) != "" {
		reader := csv.NewReader(strings.NewReader(path))
		reader.TrimLeadingSpace = true
		names, err := reader.Read()
		if err != nil {
			return "", false, err
		}
		for _, name := range names {
			if name == "$user" {
				name = h.mysqlConn.User
			}
			hasCatalog = hasCatalog || name == "pg_catalog"
			paths = append(paths, "'"+sqlStringLiteral(name)+"'")
		}
	}
	if !hasCatalog {
		paths = append([]string{"'pg_catalog'"}, paths...)
	}
	return oid + ` IN (SELECT r.oid FROM __sys__.pg_class r
JOIN __sys__.pg_namespace ns ON ns.oid = r.relnamespace
JOIN unnest([` + strings.Join(paths, ",") + `]::VARCHAR[]) WITH ORDINALITY AS path(name, pos) ON path.name = ns.nspname
QUALIFY row_number() OVER (PARTITION BY r.relname ORDER BY path.pos) = 1)`, true, nil
}

// psql substitutes a decimal relation OID into each describe query. Match the
// entire query, including repeated occurrences of the same OID, before using
// a replacement. All names, column defaults and constraints come from the
// shared pg_catalog views. The column query already runs without adaptation.
var psqlRelationOID = regexp.MustCompile(`'[0-9]+'`)

func psqlDescribeQuery(statement string) (string, bool) {
	if !strings.HasPrefix(statement, "SELECT ") || !strings.Contains(statement, "pg_catalog.") || strings.Contains(statement, "'{oid}'") {
		return "", false
	}
	oid := psqlRelationOID.FindString(statement)
	if oid == "" {
		return "", false
	}
	key := strings.ReplaceAll(strings.TrimSuffix(statement, ";"), oid, "'{oid}'")
	query, ok := psqlDescribeQueries[key]
	if !ok {
		return "", false
	}
	return strings.ReplaceAll(query, "'{oid}'", oid), true
}

// pg_get_constraintdef uses DuckDB's physical search path. If that would
// abbreviate a target hidden by PG's explicit SET search_path, use its
// fully qualified name and the same ordered keys from pg_constraint.
func (h *ConnectionHandler) runPSQLDescribe(statement, query string) error {
	if strings.Contains(query, "{fkdef}") {
		visible, explicit, err := h.psqlVisibility("r.confrelid")
		if err != nil {
			return err
		}
		definition := "pg_catalog.pg_get_constraintdef(r.oid, true)"
		if explicit {
			definition = `CASE WHEN __sys__.pg_table_is_visible(r.confrelid) AND NOT (` + visible + `) THEN
                'FOREIGN KEY (' || array_to_string(list_transform(r.key_names, lambda k: __sys__.quote_ident(k)), ', ')
                || ') REFERENCES ' || __sys__.quote_ident(r.referenced_schema) || '.' || __sys__.quote_ident(r.referenced_table)
                || '(' || array_to_string(list_transform(r.referenced_key_names, lambda k: __sys__.quote_ident(k)), ', ') || ')'
                ELSE ` + definition + ` END`
		}
		query = strings.ReplaceAll(query, "{fkdef}", definition)
	}
	return h.run(ConvertedStatement{String: ConvertToSys(query), OriginalString: statement, Tag: "SELECT"})
}

var psqlDescribeQueries = map[string]string{
	// psql uses PostgreSQL FK trigger presence to decide whether to ask for foreign keys.
	`SELECT c.relchecks, c.relkind, c.relhasindex, c.relhasrules, c.relhastriggers, c.relrowsecurity, c.relforcerowsecurity, false AS relhasoids, c.relispartition, '', c.reltablespace, CASE WHEN c.reloftype = 0 THEN '' ELSE c.reloftype::pg_catalog.regtype::pg_catalog.text END, c.relpersistence, c.relreplident, am.amname
FROM pg_catalog.pg_class c
 LEFT JOIN pg_catalog.pg_class tc ON (c.reltoastrelid = tc.oid)
LEFT JOIN pg_catalog.pg_am am ON (c.relam = am.oid)
WHERE c.oid = '{oid}'`: `SELECT c.relchecks, c.relkind, c.relhasindex, c.relhasrules, EXISTS (SELECT 1 FROM pg_catalog.pg_constraint fk WHERE fk.contype = 'f'
    AND (fk.conrelid = c.oid OR fk.confrelid = c.oid)) AS relhastriggers, c.relrowsecurity, c.relforcerowsecurity, false AS relhasoids, c.relispartition, '', c.reltablespace, CASE WHEN c.reloftype = 0 THEN '' ELSE c.reloftype::VARCHAR END, c.relpersistence, c.relreplident, am.amname
FROM pg_catalog.pg_class c
 LEFT JOIN pg_catalog.pg_class tc ON (c.reltoastrelid = tc.oid)
LEFT JOIN pg_catalog.pg_am am ON (c.relam = am.oid)
WHERE c.oid = '{oid}'`,
	`SELECT c2.relname, i.indisprimary, i.indisunique, i.indisclustered, i.indisvalid, pg_catalog.pg_get_indexdef(i.indexrelid, 0, true),
  pg_catalog.pg_get_constraintdef(con.oid, true), contype, condeferrable, condeferred, i.indisreplident, c2.reltablespace
FROM pg_catalog.pg_class c, pg_catalog.pg_class c2, pg_catalog.pg_index i
  LEFT JOIN pg_catalog.pg_constraint con ON (conrelid = i.indrelid AND conindid = i.indexrelid AND contype IN ('p','u','x'))
WHERE c.oid = '{oid}' AND c.oid = i.indrelid AND i.indexrelid = c2.oid
ORDER BY i.indisprimary DESC, c2.relname`: `SELECT i.index_name, i.indisprimary, i.indisunique, i.indisclustered, i.indisvalid,
  coalesce(pg_catalog.pg_get_indexdef(i.indexrelid),
           'art (' || array_to_string(list_transform(i.terms, lambda col: __sys__.quote_ident(col)), ', ') || ')'),
  con.definition, con.contype, con.condeferrable, con.condeferred, false AS indisreplident, 0 AS reltablespace
FROM pg_catalog.pg_index i
LEFT JOIN pg_catalog.pg_constraint con ON con.conrelid = i.indrelid AND con.conindid = i.indexrelid AND con.contype IN ('p','u')
WHERE i.indrelid = '{oid}'
ORDER BY i.indisprimary DESC, i.index_name`,
	`SELECT true as sametable, conname,
  pg_catalog.pg_get_constraintdef(r.oid, true) as condef,
  conrelid::pg_catalog.regclass AS ontable
FROM pg_catalog.pg_constraint r
WHERE r.conrelid = '{oid}' AND r.contype = 'f'
     AND conparentid = 0
ORDER BY conname`: `SELECT true AS sametable, conname, {fkdef} AS condef,
  c.relname AS ontable
FROM pg_catalog.pg_constraint r JOIN pg_catalog.pg_class c ON c.oid = r.conrelid
WHERE r.conrelid = '{oid}' AND r.contype = 'f' AND r.conparentid = 0 ORDER BY conname`,
	`SELECT conname, conrelid::pg_catalog.regclass AS ontable,
       pg_catalog.pg_get_constraintdef(oid, true) AS condef
  FROM pg_catalog.pg_constraint c
 WHERE confrelid IN (SELECT pg_catalog.pg_partition_ancestors('{oid}')
                     UNION ALL VALUES ('{oid}'::pg_catalog.regclass))
       AND contype = 'f' AND conparentid = 0
ORDER BY conname`: `SELECT conname, __sys__.quote_ident(n.nspname) || '.' || __sys__.quote_ident(c.relname) AS ontable,
  {fkdef} AS condef
FROM pg_catalog.pg_constraint r JOIN pg_catalog.pg_class c ON c.oid = r.conrelid
JOIN pg_catalog.pg_namespace n ON n.oid = c.relnamespace
WHERE r.confrelid = '{oid}' AND r.contype = 'f' AND r.conparentid = 0 ORDER BY conname`,
	// DuckDB has no PostgreSQL policies, extended statistics objects, logical
	// publications, triggers or table inheritance to report in these footers.
	`SELECT pol.polname, pol.polpermissive,
  CASE WHEN pol.polroles = '{0}' THEN NULL ELSE pg_catalog.array_to_string(array(select rolname from pg_catalog.pg_roles where oid = any (pol.polroles) order by 1),',') END,
  pg_catalog.pg_get_expr(pol.polqual, pol.polrelid),
  pg_catalog.pg_get_expr(pol.polwithcheck, pol.polrelid),
  CASE pol.polcmd
    WHEN 'r' THEN 'SELECT'
    WHEN 'a' THEN 'INSERT'
    WHEN 'w' THEN 'UPDATE'
    WHEN 'd' THEN 'DELETE'
    END AS cmd
FROM pg_catalog.pg_policy pol
WHERE pol.polrelid = '{oid}' ORDER BY 1`: `SELECT NULL::VARCHAR AS polname, false AS polpermissive, NULL::VARCHAR AS roles, NULL::VARCHAR AS qual, NULL::VARCHAR AS withcheck, NULL::VARCHAR AS cmd WHERE false`,
	`SELECT oid, stxrelid::pg_catalog.regclass, stxnamespace::pg_catalog.regnamespace::pg_catalog.text AS nsp, stxname,
pg_catalog.pg_get_statisticsobjdef_columns(oid) AS columns,
  'd' = any(stxkind) AS ndist_enabled,
  'f' = any(stxkind) AS deps_enabled,
  'm' = any(stxkind) AS mcv_enabled,
stxstattarget
FROM pg_catalog.pg_statistic_ext
WHERE stxrelid = '{oid}'
ORDER BY nsp, stxname`: `SELECT NULL::BIGINT AS oid, NULL::VARCHAR AS stxrelid, NULL::VARCHAR AS nsp, NULL::VARCHAR AS stxname, NULL::VARCHAR AS columns, false AS ndist_enabled, false AS deps_enabled, false AS mcv_enabled, NULL::INTEGER AS stxstattarget WHERE false`,
	`SELECT pubname
     , NULL
     , NULL
FROM pg_catalog.pg_publication p
     JOIN pg_catalog.pg_publication_namespace pn ON p.oid = pn.pnpubid
     JOIN pg_catalog.pg_class pc ON pc.relnamespace = pn.pnnspid
WHERE pc.oid ='{oid}' and pg_catalog.pg_relation_is_publishable('{oid}')
UNION
SELECT pubname
     , pg_get_expr(pr.prqual, c.oid)
     , (CASE WHEN pr.prattrs IS NOT NULL THEN
         (SELECT string_agg(attname, ', ')
           FROM pg_catalog.generate_series(0, pg_catalog.array_upper(pr.prattrs::pg_catalog.int2[], 1)) s,
                pg_catalog.pg_attribute
          WHERE attrelid = pr.prrelid AND attnum = prattrs[s])
        ELSE NULL END) FROM pg_catalog.pg_publication p
     JOIN pg_catalog.pg_publication_rel pr ON p.oid = pr.prpubid
     JOIN pg_catalog.pg_class c ON c.oid = pr.prrelid
WHERE pr.prrelid = '{oid}'
UNION
SELECT pubname
     , NULL
     , NULL
FROM pg_catalog.pg_publication p
WHERE p.puballtables AND pg_catalog.pg_relation_is_publishable('{oid}')
ORDER BY 1`: `SELECT NULL::VARCHAR AS pubname, NULL::VARCHAR AS qual, NULL::VARCHAR AS attrs WHERE false`,
	`SELECT t.tgname, pg_catalog.pg_get_triggerdef(t.oid, true), t.tgenabled, t.tgisinternal,
  CASE WHEN t.tgparentid != 0 THEN
    (SELECT u.tgrelid::pg_catalog.regclass
     FROM pg_catalog.pg_trigger AS u,
          pg_catalog.pg_partition_ancestors(t.tgrelid) WITH ORDINALITY AS a(relid, depth)
     WHERE u.tgname = t.tgname AND u.tgrelid = a.relid
           AND u.tgparentid = 0
     ORDER BY a.depth LIMIT 1)
  END AS parent
FROM pg_catalog.pg_trigger t
WHERE t.tgrelid = '{oid}' AND (NOT t.tgisinternal OR (t.tgisinternal AND t.tgenabled = 'D'))
ORDER BY 1`: `SELECT NULL::VARCHAR AS tgname, NULL::VARCHAR AS definition, NULL::VARCHAR AS tgenabled, false AS tgisinternal, NULL::VARCHAR AS parent WHERE false`,
	`SELECT c.oid::pg_catalog.regclass
FROM pg_catalog.pg_class c, pg_catalog.pg_inherits i
WHERE c.oid = i.inhparent AND i.inhrelid = '{oid}'
  AND c.relkind != 'p' AND c.relkind != 'I'
ORDER BY inhseqno`: `SELECT NULL::VARCHAR AS parent WHERE false`,
	`SELECT c.oid::pg_catalog.regclass, c.relkind, inhdetachpending, pg_catalog.pg_get_expr(c.relpartbound, c.oid)
FROM pg_catalog.pg_class c, pg_catalog.pg_inherits i
WHERE c.oid = i.inhrelid AND i.inhparent = '{oid}'
ORDER BY pg_catalog.pg_get_expr(c.relpartbound, c.oid) = 'DEFAULT', c.oid::pg_catalog.regclass::pg_catalog.text`: `SELECT NULL::VARCHAR AS child, NULL::VARCHAR AS relkind, false AS inhdetachpending, NULL::VARCHAR AS bound WHERE false`,
}
