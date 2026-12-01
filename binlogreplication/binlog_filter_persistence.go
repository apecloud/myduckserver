package binlogreplication

import (
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"strings"

	sqle "github.com/dolthub/go-mysql-server"
)

const replicaFiltersFilename = "replica-filters.json"

type storedReplicaFilters struct {
	Version         int      `json:"version"`
	DoDatabases     []string `json:"doDatabases"`
	IgnoreDatabases []string `json:"ignoreDatabases"`
	DoTables        []string `json:"doTables"`
	IgnoreTables    []string `json:"ignoreTables"`
}

func replicaFiltersPath(engine *sqle.Engine) string {
	return filepath.Join(getDataDir(engine), binlogPositionDirectory, replicaFiltersFilename)
}

func sortedDatabaseNames(names map[string]struct{}) []string {
	result := make([]string, 0, len(names))
	for name := range names {
		result = append(result, name)
	}
	slices.Sort(result)
	return result
}

func saveReplicaFilters(engine *sqle.Engine, rules filterMaps) error {
	dir, err := createReplicaDir(engine)
	if err != nil {
		return err
	}
	file, err := os.CreateTemp(dir, replicaFiltersFilename+".*")
	if err != nil {
		return err
	}
	defer os.Remove(file.Name())

	err = json.NewEncoder(file).Encode(storedReplicaFilters{
		Version:         1,
		DoDatabases:     sortedDatabaseNames(rules.doDatabases),
		IgnoreDatabases: sortedDatabaseNames(rules.ignoreDatabases),
		DoTables:        convertFilterMapToStringSlice(rules.doTables),
		IgnoreTables:    convertFilterMapToStringSlice(rules.ignoreTables),
	})
	if err := errors.Join(err, file.Close()); err != nil {
		return err
	}
	return os.Rename(file.Name(), filepath.Join(dir, replicaFiltersFilename))
}

func loadReplicaFilters(engine *sqle.Engine) (filterMaps, error) {
	path := replicaFiltersPath(engine)
	data, err := os.ReadFile(path)
	if err != nil {
		// Fail closed on a dangling link to the filter file.
		if errors.Is(err, os.ErrNotExist) {
			if _, statErr := os.Lstat(path); errors.Is(statErr, os.ErrNotExist) {
				return filterMaps{}, nil
			}
		}
		return filterMaps{}, err
	}
	var stored storedReplicaFilters
	if err := json.Unmarshal(data, &stored); err != nil {
		return filterMaps{}, fmt.Errorf("%s: %w", path, err)
	}
	if stored.Version != 1 {
		return filterMaps{}, fmt.Errorf("%s: unsupported filter version %d", path, stored.Version)
	}
	if stored.DoDatabases == nil || stored.IgnoreDatabases == nil || stored.DoTables == nil || stored.IgnoreTables == nil {
		return filterMaps{}, fmt.Errorf("%s: expected all four replica filter lists", path)
	}
	if slices.Contains(stored.DoDatabases, "") || slices.Contains(stored.IgnoreDatabases, "") {
		return filterMaps{}, fmt.Errorf("%s: empty database name", path)
	}
	var rules filterMaps
	rules.doDatabases = databaseFilterSet(stored.DoDatabases)
	rules.ignoreDatabases = databaseFilterSet(stored.IgnoreDatabases)
	if rules.doTables, err = parseFilterTables(stored.DoTables); err != nil {
		return filterMaps{}, fmt.Errorf("%s: %w", path, err)
	}
	if rules.ignoreTables, err = parseFilterTables(stored.IgnoreTables); err != nil {
		return filterMaps{}, fmt.Errorf("%s: %w", path, err)
	}
	return rules, nil
}

func parseFilterTables(names []string) (tableFilterMap, error) {
	tables := make(tableFilterMap)
	for _, name := range names {
		db, table, ok := strings.Cut(strings.ToLower(name), ".")
		if !ok || db == "" || table == "" {
			return nil, fmt.Errorf("invalid qualified table %q", name)
		}
		tables.add(db, table)
	}
	return tables, nil
}
