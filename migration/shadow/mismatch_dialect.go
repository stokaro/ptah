package shadow

import (
	"slices"
	"strings"

	"ptah.run/core/difftypes"
	"ptah.run/core/schemaext"
)

func projectionMismatches(table difftypes.TableDiff) []Mismatch {
	var rows []Mismatch
	appendRows := func(values []schemaext.TableProjection, direction string) {
		for _, value := range values {
			object := qualifiedObject(table.TableName, value.Name)
			rows = append(rows, Mismatch{Kind: direction + "_projection", Table: table.TableName, Object: object, Message: direction + " projection " + object})
		}
	}
	appendRows(table.ProjectionsAdded, "missing")
	appendRows(table.ProjectionsRemoved, "extra")
	return orderedObjectMismatches(rows)
}

func assumptionMismatches(table difftypes.TableDiff) []Mismatch {
	var rows []Mismatch
	appendRows := func(values []schemaext.TableAssumption, direction string) {
		for _, value := range values {
			object := qualifiedObject(table.TableName, value.Name)
			rows = append(rows, Mismatch{Kind: direction + "_assumption", Table: table.TableName, Object: object, Message: direction + " ASSUME constraint " + object})
		}
	}
	appendRows(table.AssumptionsAdded, "missing")
	appendRows(table.AssumptionsRemoved, "extra")
	return orderedObjectMismatches(rows)
}

func fullTextMismatches(changes *difftypes.FullTextChanges) []Mismatch {
	if changes == nil {
		return nil
	}
	var rows []Mismatch
	appendRows := func(catalogs []schemaext.FullTextCatalog, indexes []schemaext.FullTextIndex, direction string) {
		for _, catalog := range catalogs {
			rows = append(rows, Mismatch{Kind: direction + "_fulltext_catalog", Object: catalog.Name, Message: direction + " full-text catalog " + catalog.Name})
		}
		for _, index := range indexes {
			name := qualifiedObject(index.Schema, index.Table)
			rows = append(rows, Mismatch{Kind: direction + "_fulltext_index", Table: name, Object: name, Message: direction + " full-text index on " + name})
		}
	}
	appendRows(changes.CatalogsAdded, changes.IndexesAdded, "missing")
	appendRows(changes.CatalogsRemoved, changes.IndexesRemoved, "extra")
	return orderedObjectMismatches(rows)
}

// Report identities only. In particular a dictionary source may include private
// connection settings that do not belong in a verification error.
func definitionMismatches(diff *difftypes.SchemaDiff) []Mismatch {
	var rows []Mismatch
	for _, change := range diff.DefinedTypes {
		before, after := change.Before, change.After
		rows = append(rows, definitionMismatch("defined_type", "defined type", before.Schema, before.Name, after.Schema, after.Name))
	}
	for _, change := range diff.Dictionaries {
		before, after := change.Before, change.After
		rows = append(rows, definitionMismatch("dictionary", "dictionary", before.Schema, before.Name, after.Schema, after.Name))
	}
	return orderedObjectMismatches(rows)
}

func definitionMismatch(kind, label, oldSchema, oldName, newSchema, newName string) Mismatch {
	switch {
	case oldName == "":
		name := qualifiedObject(newSchema, newName)
		return Mismatch{Kind: "missing_" + kind, Object: name, Message: "missing " + label + " " + name}
	case newName == "":
		name := qualifiedObject(oldSchema, oldName)
		return Mismatch{Kind: "extra_" + kind, Object: name, Message: "extra " + label + " " + name}
	default:
		name := qualifiedObject(oldSchema, oldName)
		return Mismatch{Kind: kind + "_mismatch", Object: name, Message: label + " mismatch " + name}
	}
}

func orderedObjectMismatches(rows []Mismatch) []Mismatch {
	slices.SortStableFunc(rows, func(a, b Mismatch) int { return strings.Compare(a.Object, b.Object) })
	return rows
}
