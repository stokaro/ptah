package planner

import (
	"errors"
	"fmt"
	"strings"

	"ptah.run/core/difftypes"
	"ptah.run/core/planext"
	"ptah.run/core/platform"
	"ptah.run/core/platform/identifier"
	"ptah.run/internal/indexscope"
	"ptah.run/internal/sqlident"
	"ptah.run/internal/tableref"
	"ptah.run/migration/internal/identifiervalidation"
)

// ErrMovedTable is the sentinel of a refused plan that drops a table and
// creates one of the same name in another schema, or one in the same schema
// whose name differs from it only in case, or that drops a column and adds one
// to the same table whose name differs from it only in case; see
// [planext.Options.RecreateMovedTables]. errors.Is selects it through the
// [ptah.run/core/ptaherr.PlanError] the planner returns.
var ErrMovedTable = errors.New("table or column dropped and created again")

// refuseMovedTables refuses a plan that drops a table and creates one of the
// same name in another schema, unless the caller asked for it with
// [planext.Options.RecreateMovedTables].
//
// The comparison keys a table by its schema and its name, so a table whose
// schema changes is two tables to it: the plan creates the declared one empty
// and drops the held one with its rows. A database that a file with
// `SET search_path TO app` built before the reader followed the path holds
// public.t, and the same file now declares app.t; with --auto-approve the plan
// deletes the rows of public.t. The refusal stops that plan before anything
// runs and names the statement that moves the table on the target
// ([descriptor.Schemas.MoveTable]); after it, the comparison finds the table
// where the file declares it and plans nothing.
//
// Two names are the same name when their own names are one name under the
// target's rules, read as [indexscope.ConflictSemantics] reads them, and
// their schemas are not: on SQL Server under the offline rules dbo.t and
// app.T are one table name, and on PostgreSQL public.t and app."T" are two.
// Where the rules give either name no class, the names are compared as
// written. Columns are not compared: the refusal is about the rows the drop
// loses, not a guess that the two tables are one.
//
// A table respelled in case is refused the same way: one that the plan drops
// and one it creates in the same schema, whose names the target reads as two
// names and Unicode case folding reads as one ([strings.EqualFold]). A
// database an older Ptah built from `CREATE TABLE été` holds the quoted
// "été", and the same file now declares ÉTÉ, the name Oracle stores for the
// unquoted été. Measured on Oracle Free 23, `schema apply --dry-run` plans
// `CREATE TABLE "ÉTÉ"` and `DROP TABLE "été" PURGE`, and the rows of "été"
// are gone without a recycle bin to restore them from. The same holds for a
// column a table drops and adds under a respelled name: the plan writes `ADD
// ("PRÉNOM" ...)` and `DROP COLUMN "prénom"`. On PostgreSQL a quoted "Users"
// beside a declared users is the same shape. The refusal names the statement
// that renames the object on the target ([descriptor.Schemas.RenameTable],
// [descriptor.Schemas.RenameColumn]).
//
// [descriptor.Schemas.MoveTable]: ptah.run/core/platform/descriptor.Schemas.MoveTable
// [descriptor.Schemas.RenameTable]: ptah.run/core/platform/descriptor.Schemas.RenameTable
// [descriptor.Schemas.RenameColumn]: ptah.run/core/platform/descriptor.Schemas.RenameColumn
func refuseMovedTables(diff *difftypes.SchemaDiff, semantics identifier.Semantics, target string, opts planext.Options) error {
	if diff == nil || opts.RecreateMovedTables {
		return nil
	}
	conflict := indexscope.ConflictSemantics(semantics)
	for _, created := range diff.TablesAdded.Names() {
		for _, dropped := range diff.TablesRemoved.Names() {
			if movedTable(created, dropped, conflict) {
				return movedTableError(created, dropped, semantics.DefaultSchema, target, opts.MovedTablesWords(),
					schemaFirst(diff, created, conflict))
			}
			if respelledTable(created, dropped, conflict) {
				return respelledTableError(created, dropped, semantics.DefaultSchema, target, opts.MovedTablesWords())
			}
		}
	}
	for _, table := range diff.TablesModified {
		for _, added := range table.ColumnsAdded.Names() {
			for _, removed := range table.ColumnsRemoved.Names() {
				if added != removed && strings.EqualFold(added, removed) {
					return respelledColumnError(table.TableName, added, removed, semantics.DefaultSchema, target,
						opts.MovedTablesWords())
				}
			}
		}
	}
	return nil
}

// respelledTable reports whether created and dropped are two tables of one
// schema whose own names differ only in case; see [refuseMovedTables].
func respelledTable(created, dropped string, conflict identifier.Semantics) bool {
	createdSchema, createdName := tableParts(created, conflict.DefaultSchema)
	droppedSchema, droppedName := tableParts(dropped, conflict.DefaultSchema)
	createdKey := identifiervalidation.NamesakeOf(created, conflict)
	droppedKey := identifiervalidation.NamesakeOf(dropped, conflict)
	sameSchema := createdSchema == droppedSchema
	if !createdKey.Unresolved() && !droppedKey.Unresolved() {
		sameSchema = createdKey.SchemaKey == droppedKey.SchemaKey
	}
	return sameSchema && createdName != droppedName && strings.EqualFold(createdName, droppedName)
}

// respelledTableError names both tables, the rows the drop would lose, the
// statement that renames the table on target where its descriptor states one,
// and how to ask for the drop and the create. The statement spells each name
// as a renderer writes it ([sqlident.Ident]), so on Oracle a table the model
// holds as gens is written bare and reaches GENS, where a quoted "gens" names
// a table that does not exist.
func respelledTableError(created, dropped, defaultSchema, target, request string) error {
	createdSchema, createdName := tableParts(created, defaultSchema)
	droppedSchema, droppedName := tableParts(dropped, defaultSchema)
	from := tableref.Canonical(droppedSchema, droppedName)
	to := tableref.Canonical(createdSchema, createdName)
	rename := fmt.Sprintf("rename table %s to %s before the plan runs", from, to)
	if described, ok := platform.Lookup(target); ok && described.Schemas.RenameTable != "" {
		rename = "rename the table before the plan runs: " + strings.NewReplacer(
			"{table}", sqlident.QualifiedIdent(target, droppedSchema, droppedName),
			"{name}", sqlident.Ident(target, createdName),
		).Replace(described.Schemas.RenameTable)
	}
	return fmt.Errorf(
		"%w: the plan drops table %s and creates table %s, whose names differ only in case, and the rows of %s "+
			"would be lost; the comparison reads the two spellings as two tables. To keep the rows, %s. "+
			"To drop the table and create the new one, pass %s",
		ErrMovedTable, from, to, from, rename, request,
	)
}

// respelledColumnError names both columns of table, the values the drop would
// lose, the statement that renames the column on target where its descriptor
// states one, and how to ask for the drop and the add.
func respelledColumnError(table, added, removed, defaultSchema, target, request string) error {
	schema, name := tableParts(table, defaultSchema)
	qualified := tableref.Canonical(schema, name)
	rename := fmt.Sprintf("rename column %s of %s to %s before the plan runs", removed, qualified, added)
	if described, ok := platform.Lookup(target); ok && described.Schemas.RenameColumn != "" {
		rename = "rename the column before the plan runs: " + strings.NewReplacer(
			"{table}", sqlident.QualifiedIdent(target, schema, name),
			"{column}", sqlident.Ident(target, removed),
			"{name}", sqlident.Ident(target, added),
		).Replace(described.Schemas.RenameColumn)
	}
	return fmt.Errorf(
		"%w: the plan drops column %s of table %s and adds column %s, whose names differ only in case, and the "+
			"values of %s would be lost; the comparison reads the two spellings as two columns. To keep the values, "+
			"%s. To drop the column and add the new one, pass %s",
		ErrMovedTable, removed, qualified, added, removed, rename, request,
	)
}

// movedTable reports whether created and dropped are tables of one name in
// two schemas under conflict; see [refuseMovedTables].
func movedTable(created, dropped string, conflict identifier.Semantics) bool {
	createdKey := identifiervalidation.NamesakeOf(created, conflict)
	droppedKey := identifiervalidation.NamesakeOf(dropped, conflict)
	if createdKey.Unresolved() || droppedKey.Unresolved() {
		createdSchema, createdName := tableParts(created, conflict.DefaultSchema)
		droppedSchema, droppedName := tableParts(dropped, conflict.DefaultSchema)
		return createdName == droppedName && createdSchema != droppedSchema
	}
	return createdKey.NameKey == droppedKey.NameKey && createdKey.SchemaKey != droppedKey.SchemaKey
}

// schemaFirst is the words that ask for the schema of the table created
// before the move, where diff creates that schema too and the move needs it,
// and empty otherwise.
func schemaFirst(diff *difftypes.SchemaDiff, created string, conflict identifier.Semantics) string {
	schema, _ := tableParts(created, conflict.DefaultSchema)
	for _, added := range diff.SchemasAdded {
		if conflict.TableConflictKey(added.Name) == conflict.TableConflictKey(schema) {
			return "create schema " + tableref.Canonical("", schema) + " and "
		}
	}
	return ""
}

// tableParts is the schema and the own name of name, with defaultSchema for a
// name written without one.
func tableParts(name, defaultSchema string) (schema, own string) {
	ref, ok := tableref.Parse(name)
	if !ok {
		return defaultSchema, name
	}
	if !ref.Qualified {
		return defaultSchema, ref.Name
	}
	return ref.Schema, ref.Name
}

// movedTableError names both tables, the rows the drop would lose, the
// statement that moves the table on target where its descriptor states one,
// and how to ask for the drop and the create. prepare is what to do before the
// move, as [schemaFirst] words it.
func movedTableError(created, dropped, defaultSchema, target, request, prepare string) error {
	createdSchema, createdName := tableParts(created, defaultSchema)
	droppedSchema, droppedName := tableParts(dropped, defaultSchema)
	from := tableref.Canonical(droppedSchema, droppedName)
	to := tableref.Canonical(createdSchema, createdName)
	schema := tableref.Canonical("", createdSchema)
	move := fmt.Sprintf("%smove the table to %s before the plan runs", prepare, schema)
	if described, ok := platform.Lookup(target); ok && described.Schemas.MoveTable != "" {
		statement := strings.NewReplacer(
			"{table}", sqlident.QualifiedIdent(target, droppedSchema, droppedName),
			"{schema}", sqlident.Ident(target, createdSchema),
			"{name}", sqlident.Ident(target, createdName),
		).Replace(described.Schemas.MoveTable)
		move = prepare + "move the table before the plan runs: " + statement
	}
	return fmt.Errorf(
		"%w: the plan drops table %s and creates table %s, and the rows of %s would be lost; "+
			"the comparison reads a table in another schema as another table. To keep the rows, %s. "+
			"To drop the table and create the new one, pass %s",
		ErrMovedTable, from, to, from, move, request,
	)
}
