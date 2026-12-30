package lint

import (
	"fmt"
	"reflect"
	"slices"
	"strings"

	"ptah.run/catalog"
	"ptah.run/internal/lintexpr"
)

// DatabaseChange is the observable schema state after one migration, with
// added and changed flags relative to the preceding state.
type DatabaseChange struct{ objects []lintexpr.Object }

// UsesDatabaseChanges tells replay when it needs schema observations.
// The usual config validator reports malformed expressions.
func UsesDatabaseChanges(rules map[string]RuleConfig) bool {
	for name, config := range rules {
		if !config.Declares() {
			continue
		}
		expr, err := lintexpr.Compile(name, config.Match)
		if err == nil && expr.ObjectKind() != "" {
			return true
		}
	}
	return false
}

type objectKey struct{ schema, table, kind, name string }
type lintObject struct {
	object     lintexpr.Object
	definition any
}

func (o lintObject) key() objectKey {
	obj := o.object
	return objectKey{obj.Schema, obj.Table, obj.Kind, obj.Name}
}

// CompareObjects evaluates identity before comparing each definition. An
// unchanged foreign key can gain index coverage in a later migration.
func CompareObjects(before, after *catalog.Database) DatabaseChange {
	prior := make(map[objectKey]lintObject)
	for _, entry := range catalogObjects(before) {
		prior[entry.key()] = entry
	}
	var result DatabaseChange
	for _, entry := range catalogObjects(after) {
		old, exists := prior[entry.key()]
		obj := entry.object
		obj.Added = before != nil && !exists
		obj.Changed = exists && (!reflect.DeepEqual(old.object, entry.object) || !reflect.DeepEqual(old.definition, entry.definition))
		result.objects = append(result.objects, obj)
	}
	return result
}

func catalogObjects(db *catalog.Database) []lintObject {
	if db == nil {
		return nil
	}
	var result []lintObject
	indexes := make(map[string][][]string)
	for _, idx := range db.Indexes {
		key := idx.Schema + "\x00" + idx.TableName
		if idx.Condition == "" && !idx.KeyPartsIncomplete {
			indexes[key] = append(indexes[key], idx.Columns)
		}
		result = append(result, lintObject{lintexpr.Object{Kind: "index", Name: idx.Name, Schema: idx.Schema, Table: idx.TableName, Columns: idx.Columns, Unique: idx.IsUnique}, idx})
	}
	for _, table := range db.Tables {
		obj := lintexpr.Object{Kind: "table", Schema: table.Schema, Name: table.Name, RLSEnabled: table.RLSEnabled}
		for _, col := range table.Columns {
			obj.Columns = append(obj.Columns, col.Name)
			if col.IsPrimaryKey {
				obj.PrimaryKey = append(obj.PrimaryKey, col.Name)
			}
			result = append(result, lintObject{lintexpr.Object{Kind: "column", Name: col.Name, Table: table.Name, Schema: table.Schema, DataType: col.DataType, Nullable: strings.EqualFold(col.IsNullable, "YES")}, col})
		}
		key := table.Schema + "\x00" + table.Name
		if len(obj.PrimaryKey) > 0 {
			indexes[key] = append(indexes[key], obj.PrimaryKey)
		}
		result = append(result, lintObject{obj, table.Columns})
	}
	for _, fk := range db.Constraints {
		if !strings.EqualFold(fk.Type, "FOREIGN KEY") {
			continue
		}
		columns := fk.ColumnNamesOrDefault()
		name := fk.Name
		if name == "" {
			name = "(" + strings.Join(columns, ",") + ")"
		}
		candidates := indexes[fk.Schema+"\x00"+fk.TableName]
		indexed := slices.ContainsFunc(candidates, func(keys []string) bool {
			return len(columns) > 0 && len(keys) >= len(columns) && slices.Equal(keys[:len(columns)], columns)
		})
		result = append(result, lintObject{lintexpr.Object{Kind: "foreign_key", Name: name, Table: fk.TableName, Schema: fk.Schema, Columns: columns, Indexed: indexed, ReferencedTable: fk.QualifiedForeignTableName()}, fk})
	}
	return result
}

func objectFindings(file *File, expr *lintexpr.Expression, name, title, message, dialect string) []Finding {
	if !file.IsUp {
		return nil
	}
	var findings []Finding
	for _, obj := range file.databaseChange.objects {
		if obj.Kind != expr.ObjectKind() {
			continue
		}
		match, err := expr.EvaluateObject(name, lintexpr.Scope{Path: file.Path, IsUp: true, Dialect: dialect}, obj)
		if !match && err == nil {
			continue
		}
		text := message
		if err != nil {
			text = err.Error()
		}
		label := obj.Name
		if obj.Table != "" {
			label = obj.Table + "." + label
		}
		if obj.Schema != "" {
			label = obj.Schema + "." + label
		}
		findings = append(findings, Finding{Rule: name, Title: title, File: file.Path, Line: 1, Message: fmt.Sprintf("%s %s: %s", obj.Kind, label, text)})
	}
	return findings
}
