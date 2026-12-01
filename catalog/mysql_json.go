package catalog

import (
	"bytes"
	"database/sql"
	"database/sql/driver"
	"encoding/json"
	"fmt"
	"io"
	"strings"

	"github.com/duckdb/duckdb-go/v2"
)

type mysqlJSONFunction struct {
	config duckdb.ScalarFuncConfig
	run    func([]driver.Value) (any, error)
}

func (f mysqlJSONFunction) Config() duckdb.ScalarFuncConfig { return f.config }
func (f mysqlJSONFunction) Executor() duckdb.ScalarFuncExecutor {
	return duckdb.ScalarFuncExecutor{RowExecutor: f.run}
}

func registerMySQLJSONFunctions(conn *sql.Conn) error {
	text, err := duckdb.NewTypeInfo(duckdb.TYPE_VARCHAR)
	if err != nil {
		return err
	}
	config := duckdb.ScalarFuncConfig{InputTypeInfos: []duckdb.TypeInfo{text}, ResultTypeInfo: text}
	if err := duckdb.RegisterScalarUDF(conn, "mysql_json_pretty", mysqlJSONFunction{config, mysqlJSONPretty}); err != nil {
		return err
	}
	config.InputTypeInfos = []duckdb.TypeInfo{text, text}
	config.VariadicTypeInfo = text
	return duckdb.RegisterScalarUDF(conn, "mysql_json_merge_preserve", mysqlJSONFunction{config, mysqlJSONMergePreserve})
}

func mysqlJSONPretty(args []driver.Value) (any, error) {
	var out bytes.Buffer
	if err := json.Indent(&out, []byte(args[0].(string)), "", "  "); err != nil {
		return nil, err
	}
	return strings.TrimSpace(out.String()), nil
}

func mysqlJSONMergePreserve(args []driver.Value) (any, error) {
	var result any
	for i, arg := range args {
		decoder := json.NewDecoder(strings.NewReader(arg.(string)))
		decoder.UseNumber()
		var value any
		if err := decoder.Decode(&value); err != nil {
			return nil, err
		}
		if err := decoder.Decode(new(any)); err != io.EOF {
			return nil, fmt.Errorf("invalid trailing data in JSON argument %d", i+1)
		}
		if i == 0 {
			result = value
		} else {
			result = mergeJSONValues(result, value)
		}
	}
	data, err := json.Marshal(result)
	return string(data), err
}

// MySQL merges objects recursively. Other pairs are concatenated as arrays,
// wrapping each scalar or object in a single-element array first.
func mergeJSONValues(left, right any) any {
	a, leftObject := left.(map[string]any)
	b, rightObject := right.(map[string]any)
	if leftObject && rightObject {
		for key, value := range b {
			if old, exists := a[key]; exists {
				value = mergeJSONValues(old, value)
			}
			a[key] = value
		}
		return a
	}
	values, ok := left.([]any)
	if !ok {
		values = []any{left}
	}
	if more, ok := right.([]any); ok {
		return append(values, more...)
	}
	return append(values, right)
}
