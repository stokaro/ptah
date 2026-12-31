package sqlschema

import (
	"context"
	"fmt"
	"maps"
	"slices"
	"strings"

	"ptah.run/core/ast"
	"ptah.run/core/objectidentity"
	"ptah.run/core/platform/identifier"
	"ptah.run/core/ptaherr"
	"ptah.run/core/schemaext"
	"ptah.run/core/schemamodel"
	"ptah.run/internal/deporder"
	"ptah.run/internal/featureselect"
	"ptah.run/sqlsyntax/pgsyntax"
)

// applyDropTable removes each table a DROP TABLE names, with what the server
// removes along with it: its columns, indexes, constraints and triggers, its
// row security, its grants, comments and declared rows, and the sequences its
// columns own. The drop reaches every partition in the tree.
//
// A schema file is a script the server runs in order, so a table created and
// then dropped is not in the schema, and a comparison plans it away. Measured
// on MySQL 8.4.11 and PostgreSQL 18.6, `CREATE TABLE a ...; DROP TABLE a;`
// leaves no table a, and Atlas CE v1.3.0 reports the file synced with the
// database it builds (stokaro/ptah#3876).
//
// A feature object attached to a dropped table goes with it, as the server
// drops it, such as a SQL Server extended property; the read's relation
// runtime says which table an object is attached to (see
// [Options.Relations]). Without one, a DROP TABLE in a document whose model
// holds a standalone feature object is refused. A feature object that is the
// table's child, one whose identity names the table as its parent, goes with
// it too, as the model holds no child without its table.
//
// What the servers refuse is refused, before anything is removed:
//
//   - a table no file declares, unless the statement says IF EXISTS;
//   - a table another table's foreign key still refers to, unless the same
//     statement drops that table too: `ERROR 3730` on MySQL, `other objects
//     depend on it` on PostgreSQL;
//   - a table a view or a materialized view reads, on the PostgreSQL family and
//     on an engine a provider serves (see viewsBlockDrop). MySQL and MariaDB
//     keep such a view, invalid, and so does the model.
//
// CASCADE is refused as it is on DROP COLUMN: it drops objects the file does
// not list.
func applyDropTable(
	ctx context.Context, database, base *schemamodel.Database, document *Document, node *ast.DropTableNode, sourcePlatform string,
) error {
	names := node.Names
	if len(names) == 0 {
		names = []string{node.Name}
	}
	if node.Cascade {
		return fmt.Errorf(
			"DROP TABLE %s CASCADE also drops the objects that depend on the table, "+
				"which a schema file does not list; drop them by name",
			strings.Join(names, ", "))
	}
	if factsOf(sourcePlatform).statements.DropTableReachesViews && len(names) == 1 {
		name := names[0]
		if _, tableDeclared := findAlterTarget(database, base, name, sourcePlatform); !tableDeclared {
			declared := declaredViews(declaredIn(database, document), sourcePlatform)
			viewName := unqualified(normalizeSQLTableReference(sourcePlatform, name), sourcePlatform)
			if resolveDeclaredName(sourcePlatform, viewName, declared.names) >= 0 {
				return applyViewDrop(ctx, database, document, viewDrop{
					statement: "DROP TABLE", written: name, ifExists: node.IfExists,
				}, sourcePlatform)
			}
		}
	}
	var targets []alterTarget
	for _, name := range names {
		target, declared := findAlterTarget(database, base, name, sourcePlatform)
		if !declared {
			if node.IfExists {
				continue
			}
			return undeclared(fmt.Errorf("DROP TABLE %s names a table this schema does not declare", name))
		}
		if !slices.ContainsFunc(targets, func(other alterTarget) bool { return other.structName == target.structName }) {
			targets = append(targets, target)
		}
	}
	targets = withDroppedPartitions(targets)
	dropped := func(structName string) bool {
		return slices.ContainsFunc(targets, func(target alterTarget) bool { return target.structName == structName })
	}
	for _, target := range targets {
		if err := refuseDropOfRenameDeclaration(target); err != nil {
			return err
		}
		if reference := tableReference(target, dropped); reference != "" {
			return fmt.Errorf("DROP TABLE %s: %s still refers to the table", target.written, reference)
		}
	}
	if len(targets) == 0 {
		return nil
	}
	dropsTable := func(schema, table string) bool {
		qualified := schemamodel.QualifyTableName(schema, table)
		return slices.ContainsFunc(targets, func(target alterTarget) bool { return target.reachesTable(qualified) })
	}
	if err := detachFrom(ctx, document, targets[0].databases, dropsTable, sourcePlatform); err != nil {
		return fmt.Errorf("DROP TABLE %s: %w", strings.Join(names, ", "), err)
	}
	for _, target := range targets {
		target.keys = &document.keys
		target.document = document
		removeTable(target)
	}
	return nil
}

// withDroppedPartitions includes descendants before checking references. A
// reference between partitions of the same dropped tree leaves with the tree,
// but a view of one leaf still prevents the drop.
func withDroppedPartitions(targets []alterTarget) []alterTarget {
	if len(targets) == 0 {
		return targets
	}
	root := targets[0]
	tables := declaredTables(root.databases)
	children := make(map[string][]*schemamodel.Table)
	for i := range tables {
		table := &tables[i]
		if _, defined := schemaext.DefiningKind(table.Facets); !defined {
			continue
		}
		if name, ok := schemamodel.FacetParentTable(tables, *table); ok {
			children[name] = append(children[name], table)
		}
	}
	seen := make(map[string]bool, len(targets))
	for _, target := range targets {
		seen[target.structName] = true
	}
	for i := 0; i < len(targets); i++ {
		for _, child := range children[targets[i].qualified] {
			if seen[child.StructName] {
				continue
			}
			seen[child.StructName] = true
			targets = append(targets, alterTarget{
				written: child.QualifiedName(), qualified: child.QualifiedName(), structName: child.StructName,
				table: child, databases: root.databases, sourcePlatform: root.sourcePlatform,
			})
		}
	}
	return targets
}

// refuseDropOfRenameDeclaration checks the table and its columns, including
// declarations from earlier files, before any part of the table is removed.
func refuseDropOfRenameDeclaration(target alterTarget) error {
	if target.table.RenamedFrom != "" {
		return fmt.Errorf("%w: DROP TABLE %s discards an %s declaration",
			ptaherr.ErrUnsupportedFeature, target.written, renameDirective)
	}
	for _, database := range target.databases {
		for _, field := range database.Fields {
			if field.StructName == target.structName && field.RenamedFrom != "" {
				return fmt.Errorf("%w: DROP TABLE %s discards an %s declaration on column %s",
					ptaherr.ErrUnsupportedFeature, target.written, renameDirective, field.Name)
			}
		}
	}
	return nil
}

// detachFrom removes the feature objects attached to a dropped relation from every
// database, before the relation goes, since an attachment is matched by resolving the
// name it carries. Their owners' relation discovery says which relation an object is
// attached to, once for the whole statement. Relation discovery is registered per
// target, so a document that names no target detaches nothing.
func detachFrom(
	ctx context.Context, document *Document, databases []*schemamodel.Database,
	dropped func(schema, table string) bool, sourcePlatform string,
) error {
	targetName := ownerTarget(sourcePlatform)
	if targetName == "" {
		return nil
	}
	sides := make([]featureselect.Side, 0, len(databases))
	for _, database := range databases {
		sides = append(sides, featureselect.Side{Representation: schemaext.Desired, Objects: database.FeatureObjects, Coverage: database.FeatureCoverage})
	}
	bindings, err := featureselect.CaptureBindings(ctx, document.relations, targetName, identifier.ForDialect(sourcePlatform), sides...)
	if err != nil {
		return err
	}
	for _, database := range databases {
		database.FeatureObjects, database.FeatureCoverage = bindings.Detach(database.FeatureObjects, database.FeatureCoverage, dropped)
	}
	return nil
}

// tableReference names the first object outside the dropped tables that keeps
// the server from dropping the table, or returns "".
func tableReference(target alterTarget, dropped func(structName string) bool) string {
	for _, database := range target.databases {
		for _, constraint := range database.Constraints {
			if isForeignKey(constraint) && !dropped(constraint.StructName) && target.reachesTable(constraint.ForeignTable) {
				return fmt.Sprintf("the foreign key %s of %s", constraint.Name, constraint.Table)
			}
		}
		for _, field := range database.Fields {
			if field.Foreign == "" || dropped(field.StructName) {
				continue
			}
			if open := strings.Index(field.Foreign, "("); open > 0 && target.reachesTable(field.Foreign[:open]) {
				return fmt.Sprintf("the foreign key on column %s", field.Name)
			}
		}
	}
	if !viewsBlockDrop(target.sourcePlatform) {
		return ""
	}
	return viewReference(target)
}

// viewReference names the first view that reads the target table, or returns "".
//
// A body that writes the name with another schema reads a namesake of the table.
// A name without a schema may be in any schema of the session's search path,
// which a file does not state, so it blocks the drop.
func viewReference(target alterTarget) string {
	semantics := identifier.ForDialect(target.sourcePlatform)
	reads := func(body string) bool {
		if named, ok := plainlyQuoted(body); ok {
			return deporder.ReferencesRelation(named, target.qualified, semantics)
		}
		return deporder.ReferencesIdentifier(body, target.table.Name)
	}
	for _, database := range target.databases {
		for _, view := range database.Views {
			if reads(view.Body) {
				return fmt.Sprintf("view %s", view.Name)
			}
		}
		for _, view := range database.MaterializedViews {
			if reads(view.Body) {
				return fmt.Sprintf("materialized view %s", view.Name)
			}
		}
	}
	return ""
}

// plainlyQuoted returns body with each name written with Unicode escapes, such
// as U&"\0061" and U&"!0061" UESCAPE '!', as the quoted name it spells. It
// reports false for a body that holds one it cannot read, whose name could be
// any.
func plainlyQuoted(body string) (string, bool) {
	if !strings.Contains(strings.ToUpper(body), `U&"`) {
		return body, true
	}
	tokens, err := pgsyntax.Scan(body, pgsyntax.Options{})
	if err != nil {
		return "", false
	}
	var plain strings.Builder
	copied := 0
	for i := 0; i < len(tokens); i++ {
		if tokens[i].Kind != pgsyntax.QuotedIdentifier || strings.HasPrefix(tokens[i].Text(body), `"`) {
			continue
		}
		name, next, ok := pgsyntax.Value(body, tokens, i, pgsyntax.Options{})
		if !ok {
			return "", false
		}
		plain.WriteString(body[copied:tokens[i].Start])
		plain.WriteString(pgsyntax.QuoteIdentifier(name))
		copied, i = tokens[next-1].End, next-1
	}
	plain.WriteString(body[copied:])
	return plain.String(), true
}

// removeTable takes the table and everything that belongs to it out of every
// database of the target. The table goes last: the others are matched by
// resolving the table name they carry, which needs the table.
//
// What belongs to the table is matched against the target's qualified name,
// never against target.table. A DROP TABLE of several tables removes them one
// at a time, and each removal moves the tables after it in the slice that the
// next target's table points into: compared through that pointer, `DROP TABLE
// d1, d2` keeps the grants and the owned sequences of d2.
func removeTable(target alterTarget) {
	owns := func(structName, table string) bool {
		return structName == target.structName || target.reachesTable(table)
	}
	for _, database := range target.databases {
		database.Fields = slices.DeleteFunc(database.Fields, func(field schemamodel.Field) bool {
			return field.StructName == target.structName
		})
		database.EmbeddedFields = slices.DeleteFunc(database.EmbeddedFields, func(field schemamodel.EmbeddedField) bool {
			return field.StructName == target.structName
		})
		database.Indexes = slices.DeleteFunc(database.Indexes, target.ownsIndex)
		database.Constraints = slices.DeleteFunc(database.Constraints, func(constraint schemamodel.Constraint) bool {
			return owns(constraint.StructName, constraint.Table)
		})
		database.Triggers = slices.DeleteFunc(database.Triggers, func(trigger schemamodel.Trigger) bool {
			return owns(trigger.StructName, trigger.Table)
		})
		database.RLSPolicies = slices.DeleteFunc(database.RLSPolicies, func(policy schemamodel.RLSPolicy) bool {
			return owns(policy.StructName, policy.Table)
		})
		database.RLSEnabledTables = slices.DeleteFunc(database.RLSEnabledTables, func(table schemamodel.RLSEnabledTable) bool {
			return owns(table.StructName, table.Table)
		})
		database.Grants = slices.DeleteFunc(database.Grants, func(grant schemamodel.Grant) bool {
			return grant.OnTable != "" && target.reachesTable(grant.OnTable)
		})
		notChild := func(ref objectidentity.ID) bool {
			table := childTable(target.databases, ref, target.sourcePlatform)
			return table == nil || table.QualifiedName() != target.qualified
		}
		database.FeatureObjects = database.FeatureObjects.Select(notChild)
		database.FeatureCoverage = database.FeatureCoverage.SelectSubjects(func(ref objectidentity.ID) bool {
			if ref.Kind != objectidentity.KindTable {
				return notChild(ref)
			}
			table := declaredOwnerTable(target.databases, ref, target.sourcePlatform)
			return table == nil || table.QualifiedName() != target.qualified
		})
		database.ManagedData = slices.DeleteFunc(database.ManagedData, func(data schemamodel.ManagedData) bool {
			return target.reachesTable(schemamodel.QualifyTableName(data.Schema, data.Table))
		})
		// An owner names a table of the sequence's own schema, so it is
		// matched there and not resolved as a table name: resolved, the owner
		// `u.id` of app.s reaches the table public.u, and a sequence of a
		// table declared as public.t is not reached at all.
		database.Sequences = slices.DeleteFunc(database.Sequences, func(sequence schemamodel.Sequence) bool {
			table, _ := ownerOf(target.databases, sequence, target.sourcePlatform)
			return table != nil && table.QualifiedName() == target.qualified
		})
	}
	attached := &target.document.attached
	attached.only = slices.DeleteFunc(attached.only, func(index onlyIndex) bool {
		if index.table != target.qualified {
			return false
		}
		delete(attached.copies, index.key)
		return true
	})
	for key, copies := range attached.copies {
		attached.copies[key] = slices.DeleteFunc(copies, func(table string) bool { return table == target.qualified })
	}
	target.keys.forgetTable(target.qualified)
	maps.DeleteFunc(target.document.serialSequences, func(column serialColumn, _ string) bool {
		return column.table == target.structName
	})
	maps.DeleteFunc(target.document.columnUniqueKeys, func(key columnKeyName, _ bool) bool {
		return key.table == target.structName
	})
	for _, database := range target.databases {
		database.Tables = slices.DeleteFunc(database.Tables, func(table schemamodel.Table) bool {
			return table.StructName == target.structName
		})
	}
}
