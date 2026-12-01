package pgserver

import (
	"bytes"
	"regexp"
	"sort"
	"strconv"
	"strings"
	"sync"
	"unicode"

	"github.com/apecloud/myduckserver/catalog"
	"github.com/cockroachdb/cockroachdb-parser/pkg/sql/lexbase"
	"github.com/cockroachdb/cockroachdb-parser/pkg/sql/scanner"
	"github.com/dolthub/go-mysql-server/sql"
	"github.com/duckdb/duckdb-go/v2"
)

var wellKnownStatementTags = map[string]struct{}{
	"SELECT":  {},
	"INSERT":  {},
	"UPDATE":  {},
	"DELETE":  {},
	"CALL":    {},
	"PRAGMA":  {},
	"COPY":    {},
	"ALTER":   {},
	"CREATE":  {},
	"DROP":    {},
	"PREPARE": {},
	"EXECUTE": {},
	"ATTACH":  {},
	"DETACH":  {},
}

func IsWellKnownStatementTag(tag string) bool {
	_, ok := wellKnownStatementTags[tag]
	return ok
}

func GetStatementTag(stmt *duckdb.Stmt) string {
	stmtType, err := stmt.StatementType()
	if err != nil {
		return "UNKNOWN"
	}

	switch stmtType {
	case duckdb.STATEMENT_TYPE_SELECT:
		return "SELECT"
	case duckdb.STATEMENT_TYPE_INSERT:
		return "INSERT"
	case duckdb.STATEMENT_TYPE_UPDATE:
		return "UPDATE"
	case duckdb.STATEMENT_TYPE_DELETE:
		return "DELETE"
	case duckdb.STATEMENT_TYPE_CALL:
		return "CALL"
	case duckdb.STATEMENT_TYPE_PRAGMA:
		return "PRAGMA"
	case duckdb.STATEMENT_TYPE_COPY:
		return "COPY"
	case duckdb.STATEMENT_TYPE_ALTER:
		return "ALTER"
	case duckdb.STATEMENT_TYPE_CREATE:
		return "CREATE"
	case duckdb.STATEMENT_TYPE_CREATE_FUNC:
		return "CREATE FUNCTION"
	case duckdb.STATEMENT_TYPE_DROP:
		return "DROP"
	case duckdb.STATEMENT_TYPE_PREPARE:
		return "PREPARE"
	case duckdb.STATEMENT_TYPE_EXECUTE:
		return "EXECUTE"
	case duckdb.STATEMENT_TYPE_ATTACH:
		return "ATTACH"
	case duckdb.STATEMENT_TYPE_DETACH:
		return "DETACH"
	case duckdb.STATEMENT_TYPE_TRANSACTION:
		return "TRANSACTION"
	case duckdb.STATEMENT_TYPE_ANALYZE:
		return "ANALYZE"
	case duckdb.STATEMENT_TYPE_EXPLAIN:
		return "EXPLAIN"
	case duckdb.STATEMENT_TYPE_SET:
		return "SET"
	case duckdb.STATEMENT_TYPE_VARIABLE_SET:
		return "SET VARIABLE"
	case duckdb.STATEMENT_TYPE_EXPORT:
		return "EXPORT"
	case duckdb.STATEMENT_TYPE_LOAD:
		return "LOAD"
	default:
		return "UNKNOWN"
	}
}

func GuessStatementTag(query string) string {
	// Remove leading comments
	query = RemoveLeadingComments(query)
	// Remove trailing semicolon
	query = sql.RemoveSpaceAndDelimiter(query, ';')

	// Guess the statement tag by looking for the first non-identifier character
	for i, c := range query {
		if !unicode.IsLetter(c) && c != '_' {
			return strings.ToUpper(query[:i])
		}
	}
	return strings.ToUpper(query)
}

func RemoveLeadingComments(query string) string {
	i := 0
	n := len(query)

	for i < n {
		if strings.HasPrefix(query[i:], "--") {
			// Skip line comment
			end := strings.Index(query[i:], "\n")
			if end == -1 {
				return ""
			}
			i += end + 1
		} else if strings.HasPrefix(query[i:], "/*") {
			// Skip block comment with nesting support
			nestLevel := 1
			pos := i + 2
			for pos < n && nestLevel > 0 {
				if pos+1 < n {
					if query[pos] == '/' && query[pos+1] == '*' {
						nestLevel++
						pos += 2
						continue
					}
					if query[pos] == '*' && query[pos+1] == '/' {
						nestLevel--
						pos += 2
						continue
					}
				}
				pos++
			}
			if nestLevel > 0 {
				return ""
			}
			i = pos
		} else if unicode.IsSpace(rune(query[i])) {
			// Skip whitespace
			i++
		} else {
			break
		}
	}
	return query[i:]
}

// RemoveComments removes comments from a query string.
// It supports line comments (--), block comments (/* ... */), and quoted strings.
// Author: Claude Sonnet 3.5
func RemoveComments(query string) string {
	var buf bytes.Buffer
	runes := []rune(query)
	length := len(runes)
	pos := 0

	for pos < length {
		// Handle line comments
		if pos+1 < length && runes[pos] == '-' && runes[pos+1] == '-' {
			pos += 2
			for pos < length && runes[pos] != '\n' {
				pos++
			}
			if pos < length {
				buf.WriteRune('\n')
				pos++
			}
			continue
		}

		// Handle block comments
		if pos+1 < length && runes[pos] == '/' && runes[pos+1] == '*' {
			nestLevel := 1
			pos += 2
			for pos < length && nestLevel > 0 {
				if pos+1 < length {
					if runes[pos] == '/' && runes[pos+1] == '*' {
						nestLevel++
						pos += 2
						continue
					}
					if runes[pos] == '*' && runes[pos+1] == '/' {
						nestLevel--
						pos += 2
						continue
					}
				}
				pos++
			}
			continue
		}

		// Handle string literals
		if runes[pos] == '\'' || (pos+1 < length && runes[pos] == 'E' && runes[pos+1] == '\'') {
			if runes[pos] == 'E' {
				buf.WriteRune('E')
				pos++
			}
			buf.WriteRune('\'')
			pos++
			for pos < length {
				if runes[pos] == '\'' {
					buf.WriteRune('\'')
					pos++
					break
				}
				if pos+1 < length && runes[pos] == '\\' {
					buf.WriteRune('\\')
					buf.WriteRune(runes[pos+1])
					pos += 2
					continue
				}
				buf.WriteRune(runes[pos])
				pos++
			}
			continue
		}

		// Handle dollar-quoted strings
		if runes[pos] == '$' {
			start := pos
			tagEnd := pos + 1
			for tagEnd < length && (unicode.IsLetter(runes[tagEnd]) || unicode.IsDigit(runes[tagEnd]) || runes[tagEnd] == '_') {
				tagEnd++
			}
			if tagEnd < length && runes[tagEnd] == '$' {
				tag := string(runes[start : tagEnd+1])
				buf.WriteString(tag)
				pos = tagEnd + 1
				for pos < length {
					if pos+len(tag) <= length && string(runes[pos:pos+len(tag)]) == tag {
						buf.WriteString(tag)
						pos += len(tag)
						break
					}
					buf.WriteRune(runes[pos])
					pos++
				}
				continue
			}
		}

		// Handle quoted identifiers
		if runes[pos] == '"' {
			buf.WriteRune('"')
			pos++
			for pos < length {
				if runes[pos] == '"' {
					buf.WriteRune('"')
					pos++
					break
				}
				buf.WriteRune(runes[pos])
				pos++
			}
			continue
		}

		buf.WriteRune(runes[pos])
		pos++
	}

	return buf.String()
}

var (
	pgCatalogRegex     *regexp.Regexp
	initPgCatalogRegex sync.Once
)

// get the regex to match any table in pg_catalog in the query.
func getPgCatalogRegex() *regexp.Regexp {
	initPgCatalogRegex.Do(func() {
		var internalNames []string
		for _, table := range catalog.GetInternalTables() {
			if table.Schema != "__sys__" {
				continue
			}
			internalNames = append(internalNames, table.Name)
		}
		for _, view := range catalog.InternalViews {
			if view.Schema != "__sys__" {
				continue
			}
			internalNames = append(internalNames, view.Name)
		}
		sort.Slice(internalNames, func(i, j int) bool {
			return len(internalNames[i]) > len(internalNames[j])
		})
		quoted := make([]string, 0, len(internalNames))
		for _, name := range internalNames {
			quoted = append(quoted, regexp.QuoteMeta(name))
		}
		names := strings.Join(quoted, "|")
		// A marked comma is a relation separator in a FROM list. Elsewhere,
		// only three-part column references carry a catalog prefix.
		pgCatalogRegex = regexp.MustCompile(`(?i)(\b(?:FROM|JOIN|INTO)\s+|,\x00F\x00\s*)(?:"?pg_catalog"?\s*\.\s*)?"?(` + names + `)\b"?(\s*\.)?|(^|[^\w.$"])"?pg_catalog"?\s*\.\s*"?(` + names + `)\b"?(\s*\.)`)
	})
	return pgCatalogRegex
}

const pgOperand = `(?:\x00[0-9]+\x00|\$[0-9]+|(?:"[\w$]+"|[\w$]+)(?:\.(?:"[\w$]+"|[\w$]+))*)`

var (
	pgRegexOperator = regexp.MustCompile(`(?i)(` + pgOperand + `)\s+OPERATOR\(pg_catalog\.(!?~\*?)\)\s*(` + pgOperand + `)(?:\s+COLLATE\s+pg_catalog\.default\b)?`)
	pgComparison    = regexp.MustCompile(`(?i)\bOPERATOR\(pg_catalog\.(<>|<=|>=|[=<>]|!?~~\*?)\)`)
	pgCast          = regexp.MustCompile(`(?i)\bAS\s+(regclass|regtype)\s*\)`)
	pgCastStart     = regexp.MustCompile(`(?i)\bCAST\s*$`)
	// psycopg2 exposes PG int2vector as space-separated text. Keep the
	// underlying list available for pgJDBC's subscript and SQL operations.
	pgIndexOptions     = regexp.MustCompile(`(?i)\b__sys__\.pg_index\.indoption(\s*,\s*__sys__\.pg_class\.reloptions\b)`)
	pgQualifiedBuiltin = regexp.MustCompile(`(?i)(^|[^\w.$"])pg_catalog\.(replace|generate_series)\(`)
	pgJSONBuildObject  = regexp.MustCompile(`(?i)(^|[^\w.$"])(?:pg_catalog\.)?json_build_object\(`)
	pgProtectedToken   = regexp.MustCompile(`\x00([0-9]+)\x00`)
	simpleQuotedName   = regexp.MustCompile(`^"[a-zA-Z_][a-zA-Z_0-9$]*"$`)
)

// ConvertToSys applies compatibility rewrites to executable SQL. Hide literal
// text while matching, including dollar quotes and quoted punctuation. The PG
// protocol forbids NUL in SQL, so the sentinels cannot collide with user text.
func ConvertToSys(query string) string {
	if strings.IndexByte(query, 0) >= 0 {
		return query
	}
	if !strings.Contains(strings.ToLower(query), "pg_") && !getPgCatalogRegex().MatchString(query) &&
		!getSimpleStringMatchingRegex().MatchString(query) && !getPgAnyOpRegex().MatchString(query) &&
		!pgCast.MatchString(query) && !pgJSONBuildObject.MatchString(query) && !getRenamePgCatalogFuncRegex().MatchString(query) {
		return query
	}
	var masked strings.Builder
	var literals []string
	end := 0
	from := []bool{false}
	tokens := scanner.Inspect(query)
	for i, tok := range tokens {
		if tok.ID == lexbase.ERROR {
			return query
		}
		// The scanner skips comments between tokens. Leave whitespace in their
		// place so adjacent identifiers cannot run together.
		gap := query[end:tok.Start]
		if strings.Contains(gap, "/*") || strings.Contains(gap, "--") {
			masked.WriteByte(' ')
		} else {
			masked.WriteString(gap)
		}
		raw := strings.TrimRight(query[tok.Start:tok.End], " \t\r\n\f")
		end = int(tok.Start) + len(raw)
		// The FROM in IS [NOT] DISTINCT FROM takes an operand, not a relation.
		distinctFrom := tok.ID == lexbase.FROM && i >= 2 && tokens[i-1].ID == lexbase.DISTINCT &&
			(tokens[i-2].ID == lexbase.IS || (i >= 3 && tokens[i-2].ID == lexbase.NOT && tokens[i-3].ID == lexbase.IS))
		if distinctFrom || tok.ID == lexbase.SCONST || tok.ID == lexbase.BCONST || (tok.Quoted && !simpleQuotedName.MatchString(raw)) {
			masked.WriteByte(0)
			masked.WriteString(strconv.Itoa(len(literals)))
			masked.WriteByte(0)
			literals = append(literals, raw)
			continue
		}
		masked.WriteString(raw)
		level := len(from) - 1
		switch tok.ID {
		case '(':
			from = append(from, false)
		case ')':
			if level > 0 {
				from = from[:level]
			}
		case lexbase.FROM, lexbase.JOIN:
			from[level] = true
		case lexbase.SELECT, lexbase.WHERE, lexbase.GROUP, lexbase.HAVING, lexbase.ORDER, lexbase.LIMIT,
			lexbase.OFFSET, lexbase.UNION, lexbase.INTERSECT, lexbase.EXCEPT, lexbase.WINDOW:
			from[level] = false
		case ',':
			if from[level] {
				masked.WriteString("\x00F\x00")
			}
		}
	}
	code := masked.String()
	sql := getPgCatalogRegex().ReplaceAllStringFunc(code, func(match string) string {
		m := getPgCatalogRegex().FindStringSubmatch(match)
		// In FROM pg_class.user_table, pg_class names a user schema.
		if m[3] != "" {
			return match
		}
		return m[1] + m[4] + "__sys__." + m[2] + m[5] + m[6]
	})
	sql = pgRegexOperator.ReplaceAllStringFunc(sql, func(match string) string {
		m := pgRegexOperator.FindStringSubmatch(match)
		prefix, flags := "", ""
		if strings.HasPrefix(m[2], "!") {
			prefix = "NOT "
		}
		if strings.HasSuffix(m[2], "*") {
			flags = ", 'i'"
		}
		return prefix + "regexp_matches(" + m[1] + ", " + m[3] + flags + ")"
	})
	sql = pgComparison.ReplaceAllStringFunc(sql, func(match string) string {
		op := pgComparison.FindStringSubmatch(match)[1]
		switch op {
		case "~~":
			return "LIKE"
		case "!~~":
			return "NOT LIKE"
		case "~~*":
			return "ILIKE"
		case "!~~*":
			return "NOT ILIKE"
		default:
			return op
		}
	})
	sql = rewritePGCasts(sql)
	sql = pgIndexOptions.ReplaceAllString(sql, "array_to_string(__sys__.pg_index.indoption, ' ') AS indoption${1}")
	sql = pgQualifiedBuiltin.ReplaceAllString(sql, "${1}${2}(")
	sql = pgJSONBuildObject.ReplaceAllString(sql, "${1}json_object(")
	sql = ConvertPgCatalogFuncToSys(sql)
	sql = ConvertToDuckDBMacro(sql)
	sql = SimpleStrReplacement(sql)
	sql = ConvertAnyOp(sql)
	if sql == code {
		return query
	}
	sql = strings.ReplaceAll(sql, "\x00F\x00", "")
	return pgProtectedToken.ReplaceAllStringFunc(sql, func(marker string) string {
		i, _ := strconv.Atoi(marker[1 : len(marker)-1])
		return literals[i]
	})
}

// Only replace the target type of CAST(... AS ...). Nested expressions are
// common in column reflection, and a SELECT alias may also precede a ')'.
func rewritePGCasts(sql string) string {
	var out strings.Builder
	last := 0
	for _, match := range pgCast.FindAllStringSubmatchIndex(sql, -1) {
		depth := 0
		for i := match[0] - 1; i >= 0; i-- {
			if sql[i] == ')' {
				depth++
			}
			if sql[i] != '(' {
				continue
			}
			if depth > 0 {
				depth--
				continue
			}
			if pgCastStart.MatchString(sql[:i]) {
				out.WriteString(sql[last:match[2]])
				out.WriteString("VARCHAR")
				last = match[3]
			}
			break
		}
	}
	if last == 0 {
		return sql
	}
	out.WriteString(sql[last:])
	return out.String()
}

var (
	pgAnyOpRegex     *regexp.Regexp
	initPgAnyOpRegex sync.Once
)

// get the regex to match the operator 'ANY'
func getPgAnyOpRegex() *regexp.Regexp {
	initPgAnyOpRegex.Do(func() {
		pgAnyOpRegex = regexp.MustCompile(`(?i)([^\s(]+)\s*=\s*any\s*\(\s*([^)]*)\s*\)`)
	})
	return pgAnyOpRegex
}

// Replace the operator 'ANY' with a function call.
func ConvertAnyOp(sql string) string {
	re := getPgAnyOpRegex()
	return re.ReplaceAllString(sql, catalog.SchemaNameSYS+"."+catalog.MacroNameMyListContains+"($2, $1)")
}

var (
	simpleStrMatchingRegex     *regexp.Regexp
	initSimpleStrMatchingRegex sync.Once
)

// TODO(sean): This is a temporary solution. We need to find a better way to handle type cast conversion and column conversion. e.g. Iterating the AST with a visitor pattern.
// The Key must be in lowercase. Because the key used for value retrieval is in lowercase.
var simpleStringsConversion = map[string]string{
	// type cast conversion
	"::regclass": "::varchar",
	"::regtype":  "::varchar",

	// column conversion
	"proallargtypes": catalog.SchemaNameSYS + "." + catalog.MacroNameMySplitListStr + "(proallargtypes)",
	"proargtypes":    catalog.SchemaNameSYS + "." + catalog.MacroNameMySplitListStr + "(proargtypes)",
}

// This function will return a regex that matches all type casts in the query.
func getSimpleStringMatchingRegex() *regexp.Regexp {
	initSimpleStrMatchingRegex.Do(func() {
		var simpleStrings []string
		for simpleString := range simpleStringsConversion {
			simpleStrings = append(simpleStrings, regexp.QuoteMeta(simpleString))
		}
		simpleStrMatchingRegex = regexp.MustCompile(`(?i)(` + strings.Join(simpleStrings, "|") + `)`)
	})
	return simpleStrMatchingRegex
}

// This function will replace all type casts in the query with the corresponding type cast in the simpleStringsConversion map.
func SimpleStrReplacement(sql string) string {
	return getSimpleStringMatchingRegex().ReplaceAllStringFunc(sql, func(m string) string {
		return simpleStringsConversion[strings.ToLower(m)]
	})
}

var (
	renameMacroRegex     *regexp.Regexp
	initRenameMacroRegex sync.Once
	macroRegex           *regexp.Regexp
	initMacroRegex       sync.Once
)

// Match compatibility functions with an optional pg_catalog qualifier.
func getRenamePgCatalogFuncRegex() *regexp.Regexp {
	initRenameMacroRegex.Do(func() {
		var internalNames []string
		for _, view := range catalog.InternalMacros {
			if strings.ToLower(view.Schema) != "pg_catalog" {
				continue
			}
			// Quote the function name to ensure safe regex usage
			internalNames = append(internalNames, regexp.QuoteMeta(view.Name))
		}

		namesAlt := strings.Join(internalNames, "|")

		pattern := `(?i)(^|[^\w.$"])(?:pg_catalog\.)?("?(?:` + namesAlt + `)"?)\(`
		renameMacroRegex = regexp.MustCompile(pattern)
	})
	return renameMacroRegex
}

func ConvertPgCatalogFuncToSys(sql string) string {
	return getRenamePgCatalogFuncRegex().ReplaceAllString(sql, "${1}__sys__.${2}(")
}

// This function will return a regex that matches all function names
// in the list of InternalMacros. And the Macro must be a table macro.
// e.g.
//
// * A scalar macro:
// CREATE OR REPLACE MACRO udf.mul
//
//	(a, b) AS a * b,
//	(a, b, c) AS a * b * c;
//
// * A table macro:
// CREATE OR REPLACE MACRO information_schema._pg_expandarray(a) AS TABLE
// SELECT STRUCT_PACK(
//
//	x := unnest(a),
//	n := generate_series(1, array_length(a))
//
// ) AS item;
//
// SQL string:
// SELECT
//
//	(information_schema._pg_expandarray(my_key_indexes)).x,
//	information_schema._pg_expandarray(my_col_indexes),
//	udf.mul(a, b, c)
//
// FROM my_table;
//
// Then the matched function names will be "information_schema._pg_expandarray".
// The "udf.mul" will not be matched. Because it is a scalar macro.
func getPgFuncRegex() *regexp.Regexp {
	initMacroRegex.Do(func() {
		// Collect the fully qualified names of all macros.
		var macroPatterns []string
		for _, macro := range catalog.InternalMacros {
			if macro.IsTableMacro {
				qualified := regexp.QuoteMeta(macro.LogicalName())
				macroPatterns = append(macroPatterns, qualified)
			}
		}

		// Build the regular expression:
		// (\(*) - Captures leading parentheses.
		// (schema.name\s*\([^)]*\)) - Captures the macro invocation itself.
		// (\)*) - Captures trailing parentheses.
		pattern := `(?i)(\(*)(\b(?:` + strings.Join(macroPatterns, "|") + `)\([^)]*\))(\)*)`
		macroRegex = regexp.MustCompile(pattern)
	})
	return macroRegex
}

// Expand the table macro in a SELECT projection. DuckDB zips multiple
// unnests, preserving both the key column and its ordinal for composite keys.
func ConvertToDuckDBMacro(sql string) string {
	return getPgFuncRegex().ReplaceAllStringFunc(sql, func(match string) string {
		// Split the match into components using the regex's capturing groups.
		parts := getPgFuncRegex().FindStringSubmatch(match)
		if len(parts) != 4 {
			return match // Return the original match if it doesn't conform to the expected structure.
		}

		leftParens := parts[1]  // Leading parentheses.
		macroCall := parts[2]   // The macro invocation.
		rightParens := parts[3] // Trailing parentheses.
		if openParen := strings.IndexByte(macroCall, '('); openParen > 0 {
			logicalName := macroCall[:openParen]
			for _, macro := range catalog.InternalMacros {
				if macro.IsTableMacro && strings.EqualFold(logicalName, macro.LogicalName()) {
					macroCall = macro.QualifiedName() + macroCall[openParen:]
					break
				}
			}
		}

		return leftParens + "unnest(ARRAY(FROM " + macroCall + "))" + rightParens
	})
}
