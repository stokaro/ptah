package schemadiff

import (
	"fmt"
	"slices"

	"ptah.run/catalog"
	"ptah.run/core/difftypes"
	"ptah.run/core/platform"
	"ptah.run/core/platform/capability"
	"ptah.run/core/platform/identifier"
	"ptah.run/core/ptaherr"
	"ptah.run/core/schemamodel"
	"ptah.run/internal/tableref"
	"ptah.run/migration/internal/renameprojection"
)

// prepareDeclaredRenames resolves the source identity once, while both sides
// still hold their definitions. Every subsequent comparator sees the state
// after the explicit renames, including constraints and indexes on those rows.
func prepareDeclaredRenames(desired *schemamodel.Database, current *catalog.Database, dialect string,
	semantics identifier.Semantics, caps capability.Capabilities,
) (*catalog.Database, []difftypes.DeclaredRename, error) {
	if !slices.ContainsFunc(desired.Tables, func(t schemamodel.Table) bool { return t.RenamedFrom != "" }) &&
		!slices.ContainsFunc(desired.Fields, func(f schemamodel.Field) bool { return f.RenamedFrom != "" }) {
		return current, nil, nil
	}
	scope := renameScope{desired: desired, current: current, semantics: semantics, dialect: dialect, caps: caps}
	fields := make(map[string][]schemamodel.Field)
	for _, field := range desired.Fields {
		if field.RenamedFrom != "" {
			fields[field.StructName] = append(fields[field.StructName], field)
		}
	}
	if err := scope.validateClaims(fields); err != nil {
		return nil, nil, err
	}
	var tables, columns []difftypes.DeclaredRename
	for _, table := range desired.Tables {
		change, err := scope.plan(table, fields[table.StructName])
		if err != nil {
			return nil, nil, err
		}
		if change.table.From != "" {
			tables = append(tables, change.table)
		}
		columns = append(columns, change.columns...)
	}
	renamed := slices.Concat(tables, columns)
	return renameprojection.Project(current, renamed, semantics), renamed, nil
}

type renameScope struct {
	desired   *schemamodel.Database
	current   *catalog.Database
	semantics identifier.Semantics
	dialect   string
	caps      capability.Capabilities
}

type tableRenameChanges struct {
	table   difftypes.DeclaredRename
	columns []difftypes.DeclaredRename
}

// Validate the authored graph even when no rename is active. Otherwise a
// fresh database can create a source and destination that conflict on rerun.
func (s renameScope) validateClaims(fields map[string][]schemamodel.Field) error {
	declared := make(map[string]bool, len(s.desired.Tables))
	claimed := make(map[string]string)
	for _, table := range s.desired.Tables {
		declared[s.key(s.tableName(table.Schema, table.Name))] = true
	}
	for _, table := range s.desired.Tables {
		target := s.tableName(table.Schema, table.Name)
		if table.RenamedFrom != "" {
			source := s.tableName(table.Schema, table.RenamedFrom)
			if key := s.key(source); key != s.key(target) {
				if declared[key] {
					return refuseRename("%s to %s also declares its source table", source, target)
				}
				if previous, exists := claimed[key]; exists {
					return refuseRename("table %s is the source of both %s and %s", source, previous, target)
				}
				claimed[key] = target
			}
		}
		if err := s.validateColumnClaims(table, target, fields[table.StructName]); err != nil {
			return err
		}
	}
	return nil
}

func (s renameScope) validateColumnClaims(table schemamodel.Table, target string, fields []schemamodel.Field) error {
	claimed := make(map[string]string)
	for _, field := range fields {
		source := field.RenamedFrom
		key := s.semantics.ColumnIdentityKey(source)
		if key == s.semantics.ColumnIdentityKey(field.Name) {
			continue
		}
		if s.declaresColumn(table, key) {
			return refuseRename("column %s to %s on %s also declares its source column", source, field.Name, target)
		}
		if previous, exists := claimed[key]; exists {
			return refuseRename("column %s on %s is the source of both %s and %s", source, target, previous, field.Name)
		}
		claimed[key] = field.Name
	}
	return nil
}

func (s renameScope) plan(table schemamodel.Table, fields []schemamodel.Field) (tableRenameChanges, error) {
	var change tableRenameChanges
	if table.RenamedFrom == "" && len(fields) == 0 {
		return change, nil
	}
	target := s.tableName(table.Schema, table.Name)
	source := target
	if table.RenamedFrom != "" {
		source = s.tableName(table.Schema, table.RenamedFrom)
	}
	held, err := s.renameTableSource(table, source, target)
	if err != nil || held == nil {
		return change, err
	}
	if s.key(held.QualifiedName()) != s.key(target) {
		if err := s.require(capability.RenameTable, source, target); err != nil {
			return change, err
		}
		change.table = difftypes.DeclaredRename{From: s.tableName(held.Schema, held.Name), To: target}
	}
	change.columns, err = s.planColumns(held, target, fields)
	if err != nil || (change.table.From == "" && len(change.columns) == 0) {
		return change, err
	}
	return change, s.validate(table, held, change)
}

func (s renameScope) renameTableSource(table schemamodel.Table, source, target string) (*catalog.Table, error) {
	if s.tableOutside(source) || s.tableOutside(target) {
		return nil, refuseRename("%s to %s crosses the comparison's table selection", source, target)
	}
	held, destination := s.observedTable(source), s.observedTable(target)
	if held == nil {
		// The declaration can be reused after the rename has run.
		return destination, nil
	}
	if s.key(source) == s.key(target) {
		if table.RenamedFrom != "" && held.Name != table.Name {
			return nil, refuseRename("%s to %s differs only under the engine's identifier spelling rules", source, target)
		}
		return held, nil
	}
	if destination != nil || s.relationExists(target) {
		return nil, refuseRename("%s to %s conflicts with an existing destination", source, target)
	}
	return held, nil
}

func (s renameScope) planColumns(held *catalog.Table, target string, fields []schemamodel.Field) ([]difftypes.DeclaredRename, error) {
	var result []difftypes.DeclaredRename
	for _, field := range fields {
		old := field.RenamedFrom
		if s.columnOutside(held, old, field.Name) {
			return nil, refuseRename("column %s to %s on %s crosses the comparison's column selection", old, field.Name, target)
		}
		from, into := s.observedColumn(held, old), s.observedColumn(held, field.Name)
		if from == nil {
			continue
		}
		if from == into && from.Name == field.Name {
			continue
		}
		if into != nil {
			return nil, refuseRename("column %s to %s on %s conflicts with an existing destination", old, field.Name, target)
		}
		if err := s.require(capability.RenameColumnClause, old, field.Name); err != nil {
			return nil, err
		}
		result = append(result, difftypes.DeclaredRename{Table: target, From: from.Name, To: field.Name})
	}
	return result, nil
}

func (s renameScope) declaresColumn(table schemamodel.Table, key string) bool {
	return slices.ContainsFunc(s.desired.Fields, func(field schemamodel.Field) bool {
		return field.StructName == table.StructName && s.semantics.ColumnIdentityKey(field.Name) == key
	})
}

func (s renameScope) require(feature capability.Capability, from, to string) error {
	target, _ := platform.Lookup(s.dialect)
	if target.Comparison.DeclaredRenames && s.caps.Has(feature) {
		return nil
	}
	return refuseRename("%s does not support in-place rename from %s to %s for this plan", s.dialect, from, to)
}

func (s renameScope) schema(schema string) string {
	if schema == "" {
		return s.semantics.DefaultSchema
	}
	return schema
}

func (s renameScope) tableName(schema, name string) string {
	return tableref.CanonicalExact(s.schema(schema), name)
}

func (s renameScope) key(table string) string { return s.semantics.QualifiedTableIdentityKey(table) }

func (s renameScope) observedTable(table string) *catalog.Table {
	key := s.key(table)
	i := slices.IndexFunc(s.current.Tables, func(candidate catalog.Table) bool { return s.key(candidate.QualifiedName()) == key })
	if i < 0 {
		return nil
	}
	return &s.current.Tables[i]
}

func (s renameScope) observedColumn(table *catalog.Table, name string) *catalog.Column {
	key := s.semantics.ColumnIdentityKey(name)
	i := slices.IndexFunc(table.Columns, func(candidate catalog.Column) bool { return s.semantics.ColumnIdentityKey(candidate.Name) == key })
	if i < 0 {
		return nil
	}
	return &table.Columns[i]
}

func (s renameScope) tableOutside(table string) bool {
	ref, _ := tableref.Parse(table)
	key := s.key(table)
	schema := s.schema(ref.Schema)
	if !s.current.NotDescribed.DescribesSchema(schema) || slices.ContainsFunc(s.current.TablesOutOfScope, func(held string) bool { return s.key(held) == key }) {
		return true
	}
	schemaKey := s.semantics.TableIdentityKey(schema)
	if slices.ContainsFunc(s.current.SchemasOutOfScope, func(held string) bool {
		return s.semantics.TableIdentityKey(held) == schemaKey
	}) {
		return true
	}
	if slices.ContainsFunc(s.current.NamesOutOfScope, func(held catalog.ObjectName) bool {
		return held.Table == "" && s.key(tableref.CanonicalExact(held.Schema, held.Name)) == key
	}) {
		return true
	}
	if slices.ContainsFunc(s.current.UnreadTables, func(held catalog.UnreadTable) bool {
		return s.key(tableref.CanonicalExact(held.Identity.Schema.Source, held.Identity.Name.Source)) == key
	}) {
		return true
	}
	return s.observedTable(table) == nil && slices.ContainsFunc(s.current.OutOfScope.Tables, func(held catalog.Table) bool {
		return s.key(held.QualifiedName()) == key
	})
}

func (s renameScope) columnOutside(table *catalog.Table, old, target string) bool {
	key, from, to := s.key(table.QualifiedName()), s.semantics.ColumnIdentityKey(old), s.semantics.ColumnIdentityKey(target)
	return slices.ContainsFunc(s.current.OutOfScope.Tables, func(held catalog.Table) bool {
		return s.key(held.QualifiedName()) == key && slices.ContainsFunc(held.Columns, func(column catalog.Column) bool {
			name := s.semantics.ColumnIdentityKey(column.Name)
			return name == from || name == to
		})
	})
}

func (s renameScope) relationExists(table string) bool {
	key := s.key(table)
	same := func(schema, name string) bool { return s.key(tableref.CanonicalExact(schema, name)) == key }
	if slices.ContainsFunc(s.current.Sequences, func(value catalog.Sequence) bool { return same(value.Schema, value.Name) }) ||
		slices.ContainsFunc(s.current.MatViews, func(value catalog.MaterializedView) bool { return same(value.Schema, value.Name) }) ||
		slices.ContainsFunc(slices.Concat(s.current.Views, s.current.OutOfScope.Views), func(value catalog.View) bool { return same(value.Schema, value.Name) }) {
		return true
	}
	// PostgreSQL and SQLite keep index names in the relation's namespace.
	if s.semantics.IndexNamespace == identifier.IndexNamespaceSchema {
		return slices.ContainsFunc(slices.Concat(s.current.Indexes, s.current.OutOfScope.Indexes), func(index catalog.Index) bool {
			return same(index.Schema, index.Name)
		})
	}
	return false
}

func refuseRename(format string, args ...any) error {
	return fmt.Errorf("%w: renamed_from: %s", ptaherr.ErrUnsupportedFeature, fmt.Sprintf(format, args...))
}

func (s renameScope) validate(table schemamodel.Table, held *catalog.Table, change tableRenameChanges) error {
	if slices.ContainsFunc(s.desired.ManagedData, func(data schemamodel.ManagedData) bool {
		return data.StructName == table.StructName ||
			s.key(tableref.CanonicalExact(data.Schema, data.Table)) == s.key(table.QualifiedName())
	}) {
		return refuseRename("%s has declared reference data; apply its rename separately", held.QualifiedName())
	}
	return s.validateDependencies(held, change)
}
