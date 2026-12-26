package postgres

import (
	"fmt"
	"slices"
	"strings"
	"unicode/utf8"

	"ptah.run/catalog"
	"ptah.run/core/ast"
	"ptah.run/core/difftypes"
	"ptah.run/core/platform/identifier"
	"ptah.run/core/ptaherr"
	"ptah.run/internal/catalogfield"
	"ptah.run/internal/enumrebuild"
	"ptah.run/internal/pgtypename"
	"ptah.run/internal/planner/keyrelease"
	"ptah.run/internal/tableref"
)

// An enum that loses a value, or whose values change their order, is created
// again: PostgreSQL has a statement for neither. The old type is renamed and
// the new one created where the plan creates enums, ahead of every table,
// column, type and routine that may name it. The columns of the old type are
// converted with the plan's column changes, and the old type is dropped with
// the plan's enums, once the tables, columns and types the plan removes no
// longer use it.
//
// ALTER COLUMN TYPE builds the indexes and CHECK constraints of the column
// again from their text, and `s = 'a'::st` then compares the new type with the
// old one: `operator does not exist: st = st__ptah_old`. So an index with the
// column in an expression or in its predicate, and a CHECK that reads it, leave
// before the conversion and come back after it, as the catalog holds them. One
// the plan removes or replaces does not come back.

// withEnumConversions is diff with the columns of the enums it rebuilds
// converted, and an error where something else keeps the old type in use.
func withEnumConversions(diff *difftypes.SchemaDiff, target enumrebuild.Target) (*difftypes.SchemaDiff, error) {
	for _, enum := range diff.EnumsModified {
		if !enum.Rebuilds() {
			continue
		}
		blockers, err := enumrebuild.Blockers(diff, enum, target)
		if err != nil {
			return nil, err
		}
		if len(blockers) > 0 {
			return nil, fmt.Errorf("%w: %s", ptaherr.ErrUnsupportedFeature, enumrebuild.Refusal(enum, blockers))
		}
	}
	return enumrebuild.WithConversions(diff, difftypes.EnumDiff.Rebuilds, target.Semantics), nil
}

// rebuildEnum renames the enum out of the way and creates it as declared.
func rebuildEnum(result []ast.Node, enumName string, values []string) []ast.Node {
	return append(result, ast.NewRawSQL(renameEnumSQL(enumName)), ast.NewRawSQL(createEnumSQL(enumName, values)))
}

func renameEnumSQL(enumName string) string {
	return fmt.Sprintf("ALTER TYPE %s RENAME TO %s", quotePostgresIdentifierPath(enumName),
		quotePostgresIdentifier(postgresBaseName(postgresTemporaryEnumName(enumName))))
}

func createEnumSQL(enumName string, values []string) string {
	return fmt.Sprintf("CREATE TYPE %s AS ENUM (%s)", quotePostgresIdentifierPath(enumName), postgresEnumValueList(values))
}

// dropReplacedEnums drops the old type of each enum the plan created again. The
// drop takes no CASCADE: whatever still uses the old type was not converted, and
// the server names it.
func dropReplacedEnums(result []ast.Node, diff *difftypes.SchemaDiff, semantics identifier.Semantics) []ast.Node {
	for _, enumDiff := range diff.EnumsModified {
		if _, rebuilt := enumRebuild(diff.DeclaredUserTypes, enumDiff, semantics); rebuilt {
			result = append(result, ast.NewDropType(postgresTemporaryEnumName(enumDiff.EnumName)))
		}
	}
	return result
}

// addressHeldRoutines gives each statement of nodes that drops a routine the
// signature the routine has once the enums of diff are renamed. nodes are the
// statements behind the rename: DROP FUNCTION f(st) finds no function there
// that was created with the type now called st__ptah_old.
func addressHeldRoutines(nodes []ast.Node, diff *difftypes.SchemaDiff, semantics identifier.Semantics) {
	for _, enumDiff := range diff.EnumsModified {
		if _, rebuilt := enumRebuild(diff.DeclaredUserTypes, enumDiff, semantics); !rebuilt {
			continue
		}
		old := postgresBaseName(postgresTemporaryEnumName(enumDiff.EnumName))
		for _, node := range nodes {
			drop, ok := node.(*ast.DropFunctionNode)
			if !ok {
				continue
			}
			if drop.Parameters != nil {
				drop.Parameters = new(enumrebuild.Renamed(*drop.Parameters, enumDiff, old, semantics))
			}
			for i, other := range drop.Others {
				if other.Parameters != nil {
					drop.Others[i].Parameters = new(enumrebuild.Renamed(*other.Parameters, enumDiff, old, semantics))
				}
			}
		}
	}
}

// postgresTemporaryEnumName is the name the old type of an enum has while its
// columns are converted, within the 63 bytes a name has.
func postgresTemporaryEnumName(enumName string) string {
	const suffix, limit = "__ptah_old", 63
	ref, ok := tableref.Parse(enumName)
	if !ok {
		ref = tableref.Ref{Name: enumName}
	}
	name := ref.Name
	for len(name) > limit-len(suffix) {
		_, size := utf8.DecodeLastRuneInString(name)
		name = name[:len(name)-size]
	}
	return tableref.Canonical(ref.Schema, name+suffix)
}

// enumReleases are the indexes and CHECK constraints a plan takes out of the way
// of its enum conversions.
type enumReleases struct {
	// restored come back after the conversions, by table.
	restored []releasedReaders
	// removed are the ones the plan removes or replaces anyway. They go ahead
	// of the conversions instead of where the plan's removals land.
	removed keyrelease.Releases
}

type releasedReaders struct {
	table   string
	indexes []restatedIndex
	checks  []catalog.Constraint
}

// planEnumReleases finds the readers of the columns diff converts. A reader a
// generated column rebuild restates is left to it.
func planEnumReleases(diff *difftypes.SchemaDiff, generated []generatedRebuild, semantics identifier.Semantics) enumReleases {
	var releases enumReleases
	for _, tableDiff := range diff.TablesModified {
		converted := convertedColumns(diff, tableDiff, semantics)
		if len(converted) == 0 || !tableDiff.Current.HasTable() {
			continue
		}
		restated := restatedReaders(tableDiff.TableName, generated)
		released := releasedReaders{table: tableDiff.TableName}
		for _, index := range indexesComparing(tableDiff, converted) {
			if restated[index.Name] {
				continue
			}
			if ref, removed := removedIndex(diff, tableDiff.TableName, index.Name, semantics); removed {
				releases.removed.Indexes = append(releases.removed.Indexes, ref)
			} else if restated, ok := restateIndex(tableDiff.Current, index, tableDiff.TableName); ok {
				released.indexes = append(released.indexes, restated)
			}
		}
		for _, check := range checksComparing(tableDiff, converted) {
			if restated[check.Name] {
				continue
			}
			if info, removed := removedConstraint(diff, tableDiff.TableName, check.Name, semantics); removed {
				releases.removed.Constraints = append(releases.removed.Constraints, info)
			} else {
				released.checks = append(released.checks, check)
			}
		}
		if len(released.indexes)+len(released.checks) > 0 {
			releases.restored = append(releases.restored, released)
		}
	}
	return releases
}

// restatedReaders names the indexes and the CHECK constraints of table that the
// rebuild of a generated column drops and creates again.
func restatedReaders(table string, generated []generatedRebuild) map[string]bool {
	restated := make(map[string]bool)
	for _, rebuild := range generated {
		if rebuild.table != table {
			continue
		}
		for _, index := range rebuild.indexes {
			restated[index.index.Name] = true
		}
		for _, check := range rebuild.checks {
			restated[check.Name] = true
		}
	}
	return restated
}

// indexesComparing are the indexes of a table, other than the ones of its keys,
// that have one of columns in an expression or in the predicate. A key that is
// the column itself follows the column's type.
func indexesComparing(table difftypes.TableDiff, columns []string) []catalog.Index {
	keys := constraintBackedIndexNames(table.Current.Constraints)
	return slices.DeleteFunc(slices.Clone(table.Current.Indexes), func(index catalog.Index) bool {
		return index.IsPrimary || keys[index.Name] || !enumrebuild.ComparesColumn(index, columns)
	})
}

// checksComparing are the CHECK constraints of a table itself that read one of
// columns.
func checksComparing(table difftypes.TableDiff, columns []string) []catalog.Constraint {
	return slices.DeleteFunc(slices.Clone(table.Current.Constraints), func(check catalog.Constraint) bool {
		return check.Type != "CHECK" || check.CheckClause == nil || check.Inherited || catalogfield.IsNotNullRow(check) ||
			!enumrebuild.ReadsColumn(*check.CheckClause, columns)
	})
}

// convertedColumns names the columns of tableDiff that go from the old type of
// an enum diff rebuilds to the new one.
func convertedColumns(diff *difftypes.SchemaDiff, tableDiff difftypes.TableDiff, semantics identifier.Semantics) []string {
	var rebuilt pgtypename.Declared
	for _, enumDiff := range diff.EnumsModified {
		if _, ok := enumRebuild(diff.DeclaredUserTypes, enumDiff, semantics); ok {
			ref, _ := tableref.Parse(enumDiff.EnumName)
			rebuilt = append(rebuilt, pgtypename.Declaration{Schema: ref.Schema, Name: ref.Name})
		}
	}
	var names []string
	for _, column := range columnsStayingWith(tableDiff, rebuilt) {
		names = append(names, column.ColumnName)
	}
	return names
}

// columnsStayingWith are the changed columns of tableDiff whose type is one of
// types before the change and after it.
func columnsStayingWith(tableDiff difftypes.TableDiff, types pgtypename.Declared) []difftypes.ColumnDiff {
	return slices.DeleteFunc(slices.Clone(tableDiff.ColumnsModified), func(column difftypes.ColumnDiff) bool {
		before, after, _ := strings.Cut(column.Changes["type"], " -> ")
		held, isHeld := types.Find(pgtypename.Spelling{Text: before})
		declared, isDeclared := types.Find(pgtypename.Spelling{Text: after})
		return !isHeld || !isDeclared || held != declared
	})
}

// removedValueGuards are the statements that refuse a plan while a row holds a
// value an enum loses. The conversion of the column refuses the row as well, but
// by then the type is renamed and created again, and YugabyteDB, CockroachDB and
// a run without a transaction keep what ran before.
//
// Each guard is a query that returns no row where it finds nothing, as the one of
// a generated column rebuild; see [generatedRebuild.guard].
func removedValueGuards(diff *difftypes.SchemaDiff, semantics identifier.Semantics) []string {
	var guards []string
	for _, enumDiff := range diff.EnumsModified {
		if _, rebuilt := enumRebuild(diff.DeclaredUserTypes, enumDiff, semantics); !rebuilt || len(enumDiff.ValuesRemoved) == 0 {
			continue
		}
		ref, _ := tableref.Parse(enumDiff.EnumName)
		enum := pgtypename.Declared{{Schema: ref.Schema, Name: ref.Name}}
		removed := postgresEnumValueList(enumDiff.ValuesRemoved)
		var holders []string
		for _, tableDiff := range diff.TablesModified {
			for _, column := range columnsStayingWith(tableDiff, enum) {
				name := quotePostgresIdentifier(column.ColumnName)
				holds := name + "::text IN (" + removed + ")"
				if held, _, _ := strings.Cut(column.Changes["type"], " -> "); strings.HasSuffix(held, "]") {
					holds = name + "::text[] && ARRAY[" + removed + "]"
				}
				holders = append(holders, fmt.Sprintf("    SELECT %s || count(*)::text || ')' AS holder FROM %s WHERE %s HAVING count(*) > 0",
					quotePostgresLiteral("column "+column.ColumnName+" of table "+tableDiff.TableName+" (rows: "), quotePostgresIdentifierPath(tableDiff.TableName), holds))
			}
		}
		if len(holders) > 0 {
			subject := quotePostgresLiteral("refusing to take " + removed + " out of enum " + enumDiff.EnumName + " while rows hold it: ")
			guards = append(guards, fmt.Sprintf("SELECT (%s || string_agg(holder, ', ' ORDER BY holder))::integer\nFROM (\n%s\n) holders\nHAVING count(*) > 0",
				subject, strings.Join(holders, "\n    UNION ALL\n")))
		}
	}
	return guards
}

func removedIndex(diff *difftypes.SchemaDiff, table, name string, semantics identifier.Semantics) (difftypes.IndexRef, bool) {
	removals := diff.IndexRemovals()
	at := slices.IndexFunc(removals, func(ref difftypes.IndexRef) bool {
		return ref.Name == name && semantics.QualifiedTableIdentityKey(ref.TableName) == semantics.QualifiedTableIdentityKey(table)
	})
	if at < 0 {
		return difftypes.IndexRef{}, false
	}
	return removals[at], true
}

func removedConstraint(diff *difftypes.SchemaDiff, table, name string, semantics identifier.Semantics) (difftypes.ConstraintRemovalInfo, bool) {
	at := slices.IndexFunc(diff.ConstraintsRemoved, func(info difftypes.ConstraintRemovalInfo) bool {
		return info.Name == name && semantics.QualifiedTableIdentityKey(info.TableName) == semantics.QualifiedTableIdentityKey(table)
	})
	if at < 0 {
		return difftypes.ConstraintRemovalInfo{}, false
	}
	return diff.ConstraintsRemoved[at], true
}

// releaseEnumReaders drops the readers that come back.
func releaseEnumReaders(result []ast.Node, releases enumReleases) []ast.Node {
	for _, released := range releases.restored {
		for _, index := range released.indexes {
			result = append(result, ast.NewDropIndex(index.name()))
		}
		for _, check := range released.checks {
			result = append(result, &ast.AlterTableNode{Name: released.table, Operations: []ast.AlterOperation{
				&ast.DropConstraintOperation{ConstraintName: check.Name},
			}})
		}
	}
	return result
}

// restoreEnumReaders creates again what [releaseEnumReaders] dropped, each with
// its comment.
func restoreEnumReaders(result []ast.Node, releases enumReleases) []ast.Node {
	for _, statement := range releases.restatements() {
		result = append(result, ast.NewRawSQL(statement))
	}
	return result
}

// restatements are the statements that bring the released readers back.
func (r enumReleases) restatements() []string {
	var statements []string
	for _, released := range r.restored {
		for _, index := range released.indexes {
			statements = append(statements, index.statements()...)
		}
		for _, check := range released.checks {
			statements = append(statements, restatedCheck(released.table, check)...)
		}
	}
	return statements
}
