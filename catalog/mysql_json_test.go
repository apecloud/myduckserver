package catalog

import (
	"database/sql/driver"
	"testing"
)

func TestMySQLJSONMergePreserve(t *testing.T) {
	got, err := mysqlJSONMergePreserve([]driver.Value{
		`{"a":{"n":9007199254740993},"b":null}`, `{"a":{"n":[1,2]},"b":3}`, `{"a":{"n":4}}`,
	})
	if err != nil || got != `{"a":{"n":[9007199254740993,1,2,4]},"b":[null,3]}` {
		t.Fatalf("merge returned %v, %v", got, err)
	}
}
