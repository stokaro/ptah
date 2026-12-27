package atlasfilter

import (
	"fmt"
	"slices"

	"ptah.run/core/platform/identifier"
	"ptah.run/core/schemamodel"
	"ptah.run/internal/tableref"
)

// A projection that keeps the old table but removes its rename declaration
// would compare the old table as a removal. The converse is checked during
// comparison, where the observed state can distinguish a hidden source from
// a database that has already renamed it.
func (s *scopeSelection) refuseIncludedRenameSources(tables []schemamodel.Table) error {
	if len(s.selectors) == 0 {
		return nil
	}
	probe := *s
	for _, table := range tables {
		if table.RenamedFrom == "" {
			continue
		}
		source := renameSourceSpelling(table.RenamedFrom, s.fold)
		if !probe.selected(typeList("table"), table.Schema, table.Name) && probe.selected(typeList("table"), table.Schema, source) {
			return renameTargetOutsideSelection(tableref.Canonical(table.Schema, table.RenamedFrom), table.QualifiedName())
		}
	}
	return nil
}

// Refuse removing a declaration whose source remains selected. Test the
// selectors against a source name without marking an exclusion as matched:
// a hint written in a file does not establish that the database holds it.
func (s *exclusionState) refuseExcludedRenameTargets(schema *schemamodel.Database) error {
	for _, table := range schema.Tables {
		if table.RenamedFrom == "" || !s.tableExcluded(table.Schema, table.Name) || s.schemaExcluded(table.Schema) {
			continue
		}
		source := renameSourceSpelling(table.RenamedFrom, s.fold)
		if !s.excludesRenameName("table", s.nameCandidates(table.Schema, source)) {
			return renameTargetOutsideSelection(tableref.Canonical(table.Schema, table.RenamedFrom), table.QualifiedName())
		}
	}
	tables := generatedTableByStruct(schema.Tables)
	for _, field := range schema.Fields {
		if field.RenamedFrom == "" {
			continue
		}
		table, ok := tables[field.StructName]
		if !ok || s.tableExcluded(table.Schema, table.Name) ||
			!s.excludesRenameName("column", s.columnNameCandidates(table.Schema, table.Name, field.Name)) {
			continue
		}
		source := renameSourceSpelling(field.RenamedFrom, s.fold)
		// The table may already have its new name if the column is still old.
		// A qualifier that excludes the target column must also exclude its
		// possible source on either name of the table.
		owners := []string{table.Name}
		if table.RenamedFrom != "" {
			owners = append(owners, renameSourceSpelling(table.RenamedFrom, s.fold))
		}
		for _, owner := range owners {
			if !s.excludesRenameName("column", s.columnNameCandidates(table.Schema, owner, source)) {
				return renameTargetOutsideSelection(tableref.Column(table.Schema, owner, field.RenamedFrom),
					tableref.Column(table.Schema, table.Name, field.Name))
			}
		}
	}
	return nil
}

func (s *exclusionState) excludesRenameName(kind string, candidates []string) bool {
	return slices.ContainsFunc(s.patterns, func(pattern resourcePattern) bool {
		return pattern.matches(kind, candidates...)
	})
}

func renameSourceSpelling(stored string, fold identifier.Fold) string {
	if fold == "" {
		return stored
	}
	return tableref.CanonicalExact("", stored)
}

func renameTargetOutsideSelection(source, target string) error {
	return fmt.Errorf("renamed_from: selection keeps source %q but excludes destination %q; select both names or exclude both", source, target)
}
