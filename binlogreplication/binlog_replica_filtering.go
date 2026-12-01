// Copyright 2023 Dolthub, Inc.
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package binlogreplication

import (
	"fmt"
	"slices"
	"strings"
	"sync"

	"github.com/dolthub/go-mysql-server/sql"
	"github.com/dolthub/vitess/go/mysql"
)

// filterConfiguration defines the binlog filtering rules applied on the replica.
type filterConfiguration struct {
	mu sync.Mutex
	filterMaps
}

// Published maps are immutable. A pending update can share the unchanged lists.
type filterMaps struct {
	// doDatabases holds a map of database names that SHOULD be replicated.
	doDatabases map[string]struct{}
	// ignoreDatabases holds a map of database names that should NOT be replicated.
	ignoreDatabases map[string]struct{}
	// doTables holds a map of database name to map of table names, indicating tables that SHOULD be replicated.
	doTables tableFilterMap
	// ignoreTables holds a map of database name to map of table names, indicating tables that should NOT be replicated.
	ignoreTables tableFilterMap
}

// newFilterConfiguration creates a new filterConfiguration instance and initializes members.
func newFilterConfiguration() *filterConfiguration {
	return &filterConfiguration{}
}

func (fc *filterConfiguration) snapshot() filterMaps {
	fc.mu.Lock()
	defer fc.mu.Unlock()
	return fc.filterMaps
}

func (fc *filterConfiguration) replace(rules filterMaps) {
	fc.mu.Lock()
	defer fc.mu.Unlock()
	fc.filterMaps = rules
}

func databaseFilterSet(databases []string) map[string]struct{} {
	set := make(map[string]struct{}, len(databases))
	for _, db := range databases {
		set[strings.ToLower(db)] = struct{}{}
	}
	return set
}

type tableFilterMap map[string]map[string]struct{}

func (tables tableFilterMap) add(db, table string) {
	if tables[db] == nil {
		tables[db] = make(map[string]struct{})
	}
	tables[db][table] = struct{}{}
}

func tableFilterSet(tables []sql.UnresolvedTable) (tableFilterMap, error) {
	set := make(tableFilterMap)
	for _, table := range tables {
		db := table.Database().Name()
		if db == "" {
			return nil, fmt.Errorf("no database specified for table '%s'; all filter table names must be qualified with a database name", table.Name())
		}
		if strings.Contains(db, ".") || table.Name() == "" {
			return nil, fmt.Errorf("invalid qualified filter table %q.%q", db, table.Name())
		}
		set.add(strings.ToLower(db), strings.ToLower(table.Name()))
	}
	return set, nil
}

// isTableFilteredOut returns true if the table identified by |tableMap| has been filtered out on this replica and
// should not have any updates applied from binlog messages.
func (fc *filterConfiguration) isTableFilteredOut(ctx *sql.Context, tableMap *mysql.TableMap) bool {
	if fc == nil {
		return false
	}

	table := strings.ToLower(tableMap.Name)
	db := strings.ToLower(tableMap.Database)

	fc.mu.Lock()
	defer fc.mu.Unlock()

	// If any filter doDatabase options are specified, then a database MUST be listed in the set
	// for it to be replicated. doDatabase options are processed BEFORE ignoreDatabase options.
	// https://dev.mysql.com/doc/refman/8.4/en/replication-rules-db-options.html
	if len(fc.doDatabases) > 0 {
		if _, ok := fc.doDatabases[db]; !ok {
			ctx.GetLogger().Tracef("skipping database %s (not in doDatabases)", db)
			return true
		}
	} else if len(fc.ignoreDatabases) > 0 {
		if _, ok := fc.ignoreDatabases[db]; ok {
			ctx.GetLogger().Tracef("skipping database %s (in ignoreDatabases)", db)
			return true
		}
	}

	// If any filter doTable options are specified, then a table MUST be listed in the set
	// for it to be replicated. doTables options are processed BEFORE ignoreTables options.
	// If a table appears in both doTable and ignoreTables, it is ignored.
	// https://dev.mysql.com/doc/refman/8.0/en/replication-rules-table-options.html
	if len(fc.doTables) > 0 {
		if doTables, ok := fc.doTables[db]; ok {
			if _, ok := doTables[table]; !ok {
				ctx.GetLogger().Tracef("skipping table %s.%s (not in doTables) ", tableMap.Database, tableMap.Name)
				return true
			}
		}
	}

	if len(fc.ignoreTables) > 0 {
		if ignoredTables, ok := fc.ignoreTables[db]; ok {
			if _, ok := ignoredTables[table]; ok {
				// If this table is being ignored, don't process any further
				ctx.GetLogger().Tracef("skipping table %s.%s (in ignoreTables)", tableMap.Database, tableMap.Name)
				return true
			}
		}
	}

	return false
}

// convertFilterMapToStringSlice converts the specified |filterMap| into a string slice, by iterating over every
// key in the top level map, which stores a database name, and for each of those keys, iterating over every key
// in the inner map, which stores a table name. Each table name is qualified with the matching database name and the
// results are returned as a slice of qualified table names.
func convertFilterMapToStringSlice(filterMap tableFilterMap) []string {
	tableNames := make([]string, 0, len(filterMap))
	for dbName, tableMap := range filterMap {
		for tableName := range tableMap {
			tableNames = append(tableNames, fmt.Sprintf("%s.%s", dbName, tableName))
		}
	}
	slices.Sort(tableNames)
	return tableNames
}
