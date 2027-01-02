package catalog

import "github.com/dolthub/go-mysql-server/sql"

type SQLDialect uint8

const (
	DialectMySQL SQLDialect = iota
	DialectPostgres
	dialectSensitive // original protocol-independent sensitive SQL scan
)

// ValidateReadOnlySQL checks the original wire batch before any statement runs.
// This also covers statements the frontend parser passes straight to DuckDB.
func ValidateReadOnlySQL(query string, dialect SQLDialect) error {
	for _, stmt := range splitSQLStatements(query, nil, dialect) {
		if len(stmt) != 0 && !readOnlyStatement(stmt) {
			return sql.ErrReadOnly.New()
		}
	}
	return nil
}

func readOnlyStatement(t []sqlToken) bool {
	switch {
	case keywordToken(t[0], "show", "use", "begin", "commit", "end", "rollback", "savepoint", "release", "deallocate", "discard"):
		return readOnlyBody(t, false)
	case keywordToken(t[0], "start"):
		return len(t) > 1 && keywordToken(t[1], "transaction") && readOnlyBody(t, false)
	case keywordToken(t[0], "set", "reset"):
		for i, tok := range t {
			// MySQL also accepts a quoted scope after @@.
			if i >= 2 && keywordToken(t[i-1], "@") && keywordToken(t[i-2], "@") {
				tok.quoted = false
			}
			if keywordToken(tok, "global", "persist", "persist_only") {
				return false
			}
		}
		return !(len(t) > 1 && keywordToken(t[1], "password") ||
			len(t) > 2 && keywordToken(t[1], "default") && keywordToken(t[2], "role")) && readOnlyBody(t, false)
	case keywordToken(t[0], "desc", "describe", "explain"):
		return readOnlyPlan(t)
	}
	return readOnlyQuery(t)
}

func readOnlyPlan(t []sqlToken) bool {
	describe := !keywordToken(t[0], "explain")
	t = t[1:]
	if len(t) == 0 {
		return false
	}
	if describe && !keywordToken(t[0], "analyze", "format", "(", "select", "from", "table", "values", "with",
		"delete", "insert", "update", "replace", "merge", "copy", "create", "alter", "drop", "truncate",
		"call", "attach", "detach", "export", "import", "load", "execute", "do", "prepare", "pragma", "install") {
		// DESCRIBE [schema.]table [column].
		for len(t) >= 3 && keywordToken(t[1], ".") {
			t = t[2:]
		}
		return len(t) <= 2
	}
	for len(t) > 0 && keywordToken(t[0], "analyze", "verbose", "extended", "partitions") {
		t = t[1:]
	}
	if len(t) > 0 && keywordToken(t[0], "format") {
		t = t[1:]
		if len(t) > 0 && keywordToken(t[0], "=") {
			t = t[1:]
		}
		if len(t) == 0 {
			return false
		}
		t = t[1:]
	}
	if len(t) > 0 && keywordToken(t[0], "(") {
		if end := matchingParen(t); end > 0 && end+1 < len(t) && !keywordToken(t[1], "select", "values", "table", "from", "with", "(") {
			t = t[end+1:]
		}
	}
	return readOnlyQuery(t)
}

// matchingParen returns the closing token of a leading parenthesized group.
func matchingParen(t []sqlToken) int {
	depth := 0
	for i, tok := range t {
		if tok.quoted || tok.string {
			continue
		}
		switch tok.text {
		case "(":
			depth++
		case ")":
			depth--
			if depth == 0 {
				return i
			}
		}
	}
	return -1
}

func readOnlyQuery(t []sqlToken) bool {
	if len(t) == 0 {
		return false
	}
	if keywordToken(t[0], "with") {
		t = t[1:]
		if len(t) > 0 && keywordToken(t[0], "recursive") {
			t = t[1:]
		}
		for {
			if len(t) < 2 {
				return false
			}
			t = t[1:]                    // CTE name
			if keywordToken(t[0], "(") { // column names
				end := matchingParen(t)
				if end < 0 {
					return false
				}
				t = t[end+1:]
			}
			if len(t) == 0 || !keywordToken(t[0], "as") {
				return false
			}
			t = t[1:]
			for len(t) > 0 && keywordToken(t[0], "not", "materialized") {
				t = t[1:]
			}
			if len(t) == 0 || !keywordToken(t[0], "(") {
				return false
			}
			end := matchingParen(t)
			if end < 0 || !readOnlyQuery(t[1:end]) {
				return false
			}
			t = t[end+1:]
			if len(t) == 0 || !keywordToken(t[0], ",") {
				return readOnlyQuery(t)
			}
			t = t[1:]
		}
	}
	if !keywordToken(t[0], "select", "values", "table", "from", "(") {
		return false
	}
	return readOnlyBody(t, true)
}

// CTE headers have already been consumed by readOnlyQuery. Track the current
// FROM item only at query depth zero, never inside e.g. TRIM(x FROM '...').
func readOnlyBody(t []sqlToken, query bool) bool {
	depth, source := 0, -1
	for i := 0; i < len(t); i++ {
		tok := t[i]
		if tok.string {
			continue
		}
		if keywordToken(tok, "(") {
			if i+1 == len(t) {
				return false
			}
			// TRIM(FROM '...') is a scalar expression, unlike (FROM t SELECT ...).
			if i == 0 || keywordToken(t[i+1], "select", "with", "values", "table") ||
				keywordToken(t[i+1], "from") && !keywordToken(t[i-1], "trim") {
				end := matchingParen(t[i:])
				if end < 0 || !readOnlyQuery(t[i+1:i+end]) {
					return false
				}
				i += end
			} else {
				depth++
			}
			continue
		}
		if keywordToken(tok, ")") {
			depth--
			continue
		}
		if query && depth == 0 {
			switch {
			case keywordToken(tok, "into"):
				return false
			case keywordToken(tok, "from") && (i == 0 || !keywordToken(t[i-1], "distinct")),
				source >= 0 && keywordToken(tok, "join", ","):
				source = i + 1
				for source < len(t) && keywordToken(t[source], "lateral", "only") {
					source++
				}
				// DuckDB replacement scans can open files in engine-reserved paths.
				if source == len(t) || t[source].string {
					return false
				}
			case keywordToken(tok, "select", "where", "group", "having", "qualify", "window",
				"order", "limit", "offset", "union", "except", "intersect"):
				source = -1
			}
		}
		// Match the final identifier, including qualified and chained calls.
		switch tokenLower(tok) {
		case "load_file", "nextval", "query", "query_table", "json_execute_serialized_sql",
			"read_blob", "read_text", "glob", "read_duckdb", "enable_logging", "read_csv", "read_csv_auto", "sniff_csv",
			"read_json", "read_json_auto", "read_json_objects", "read_json_objects_auto",
			"read_ndjson", "read_ndjson_auto", "read_ndjson_objects",
			"read_parquet", "parquet_scan", "parquet_metadata", "parquet_schema", "parquet_file_metadata",
			"parquet_kv_metadata", "parquet_full_metadata", "parquet_bloom_probe",
			"ducklake_add_data_files", "ducklake_set_commit_message",
			"ducklake_expire_snapshots", "ducklake_delete_orphaned_files", "ducklake_cleanup_old_files",
			"ducklake_flush_inlined_data", "ducklake_merge_adjacent_files", "ducklake_rewrite_data_files", "ducklake_set_option":
			alias := depth == 0 && source >= 0 && i > source && afterRelation(t[source:i])
			if !alias && isFunctionCall(t, i) {
				return false
			}
		}
	}
	return depth == 0
}

// afterRelation reports whether a nonempty token prefix ends exactly where
// a table alias with a column list can start, after a relation and optional AS.
func afterRelation(t []sqlToken) bool {
	if keywordToken(t[len(t)-1], "as") {
		t = t[:len(t)-1]
	}
	if len(t) == 0 {
		return false
	}
	for len(t) >= 3 && keywordToken(t[1], ".") {
		t = t[2:]
	}
	if !keywordToken(t[0], "(") {
		t = t[1:] // table or table function name
	}
	return len(t) == 0 || keywordToken(t[0], "(") && matchingParen(t) == len(t)-1
}
