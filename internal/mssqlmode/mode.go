// Package mssqlmode validates table storage and system-time metadata
// before SQL Server schema generation or planning.
package mssqlmode

import (
	"cmp"
	"fmt"
	"slices"

	"ptah.run/catalog"
	"ptah.run/core/difftypes"
	"ptah.run/core/platform"
	"ptah.run/core/platform/descriptor"
	"ptah.run/core/platform/identifier"
	"ptah.run/core/schemaext"
	"ptah.run/core/schemamodel"
	"ptah.run/internal/sqlservername"
)

// Enabled reports whether the target uses Transact-SQL.
func Enabled(dialect string) bool {
	d, ok := platform.Lookup(dialect)
	return ok && d.Grammar.Routines.Body == descriptor.RoutineTransactSQL
}

// Validate checks attributes which cannot be expressed together.
func Validate(m *schemaext.TableMode) error {
	if m == nil {
		return nil
	}
	if m.Graph != "" {
		if m.Graph != "NODE" && m.Graph != "EDGE" {
			return fmt.Errorf("graph requires NODE or EDGE")
		}
		if m.Period != nil || m.MemoryOptimized {
			return fmt.Errorf("graph cannot be combined with a system period or memory_optimized")
		}
	}
	p := m.Period
	if p == nil {
		return nil
	}
	if p.Start == "" || p.End == "" || p.Start == p.End {
		return fmt.Errorf("PERIOD FOR SYSTEM_TIME requires distinct start and end columns")
	}
	if (p.HistoryTable != "" || p.Retention != 0 || p.Unit != "") && !p.Versioned {
		return fmt.Errorf("history requires SYSTEM_VERSIONING = ON")
	}
	if p.Retention != 0 || p.Unit != "" {
		if p.Retention <= 0 || !slices.Contains([]string{"DAY", "WEEK", "MONTH", "YEAR"}, p.Unit) {
			return fmt.Errorf("history retention requires a positive integer and DAY, WEEK, MONTH or YEAR")
		}
	}
	return nil
}
func normalized(m *schemaext.TableMode) schemaext.TableMode {
	if m == nil {
		return schemaext.TableMode{}
	}
	return *m
}

// Check refuses changes that would lose a history table or require a rebuild.
// An unnamed history table lets SQL Server choose the physical name.
func Check(desired *schemamodel.Database, current *catalog.Database, dialect string, semantics identifier.Semantics) error {
	defaultSchema := semantics.DefaultSchema
	key := func(schema, name string) string {
		return sqlservername.Identity(semantics, schema, name)
	}
	held := make(map[string]schemaext.TableMode)
	for _, table := range current.Tables {
		held[key(table.Schema, table.Name)] = normalized(table.Mode)
	}
	for _, table := range desired.Tables {
		name := key(table.Schema, table.Name)
		before, exists := held[name]
		delete(held, name)
		after := normalized(table.Mode)
		if before == (schemaext.TableMode{}) && after == (schemaext.TableMode{}) {
			continue
		}
		if !Enabled(dialect) {
			return fmt.Errorf("SQL Server table mode on %s is unsupported for %s", name, dialect)
		}
		if err := Validate(table.Mode); err != nil {
			return fmt.Errorf("table %s: %w", name, err)
		}
		if !exists {
			continue
		}
		if before.MemoryOptimized != after.MemoryOptimized {
			return fmt.Errorf("table %s: changing MEMORY_OPTIMIZED requires a rebuild", name)
		}
		if before.Graph != after.Graph {
			return fmt.Errorf("table %s: changing graph NODE or EDGE requires a rebuild", name)
		}
		if !periodsMatch(before.Period, after.Period, cmp.Or(table.Schema, defaultSchema), semantics) {
			return fmt.Errorf("table %s: changing PERIOD FOR SYSTEM_TIME or SYSTEM_VERSIONING requires an explicit migration", name)
		}
	}
	for _, table := range current.Tables {
		name := key(table.Schema, table.Name)
		mode := held[name]
		if err := checkDrop(name, &mode); err != nil && desired.NotDescribed.DescribesSchema(cmp.Or(table.Schema, defaultSchema)) {
			return err
		}
	}
	return nil
}

// ValidateRollback checks the actual additions after policy filtering.
// Reverse plans invert the diff without comparing the target again. SQL
// Server rejects a bare DROP TABLE while versioning is on. Turning it off
// and dropping the pair could destroy a history table that already existed
// when the migration attached it.
func ValidateRollback(added difftypes.TableChanges) error {
	for _, creation := range added {
		if err := checkDrop(creation.Name, creation.Table.Mode); err != nil {
			return err
		}
	}
	return nil
}

func checkDrop(name string, mode *schemaext.TableMode) error {
	if mode != nil && mode.Period != nil && mode.Period.Versioned {
		return fmt.Errorf("cannot drop system-versioned table %s and its history implicitly", name)
	}
	return nil
}

func periodsMatch(before, after *schemaext.SystemPeriod, schema string, semantics identifier.Semantics) bool {
	if after == nil || before == nil {
		return before == after
	}
	normalizedPeriod := func(p schemaext.SystemPeriod) schemaext.SystemPeriod {
		p.Start = semantics.ColumnIdentityKey(p.Start)
		p.End = semantics.ColumnIdentityKey(p.End)
		if after.HistoryTable == "" {
			p.HistoryTable = ""
		} else {
			p.HistoryTable = sqlservername.Identity(semantics, cmp.Or(p.HistorySchema, schema), p.HistoryTable)
		}
		p.HistorySchema = ""
		return p
	}
	return normalizedPeriod(*before) == normalizedPeriod(*after)
}
