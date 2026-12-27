package oraclelowering

import (
	"fmt"
	"slices"
	"strings"

	"ptah.run/catalog"
	"ptah.run/core/platform"
	"ptah.run/core/ptaherr"
	"ptah.run/core/schemamodel"
	"ptah.run/internal/sqlident"
)

// refuseKeptTables refuses a declared table with the name Oracle gives one it
// keeps for another object, where current holds no table of that name. A file an
// older read wrote declares the log of a materialized view as a table, and
// applied to another database it creates a table no view refreshes from. A nil
// current is no database to create anything in.
func refuseKeptTables(desired *schemamodel.Database, current *catalog.Database) error {
	if current == nil {
		return nil
	}
	for _, table := range desired.Tables {
		name := sqlident.StoredName(platform.Oracle, table.Name)
		advice := keptTableAdvice(name, desired)
		if advice == "" || holdsTable(current, name) {
			continue
		}
		subject := "table " + name
		return &ptaherr.CapabilityError{Dialect: platform.Oracle, Feature: subject, Err: ptaherr.ErrUnsupportedFeature,
			Message: subject + ": " + advice + ", and remove its CREATE TABLE and its indexes from the schema"}
	}
	return nil
}

// keptTableAdvice says which statement creates the table name, and is empty for
// a name the user may have chosen. The log of a materialized view and the
// update log of one have the name of their object in their own, so a table such
// as MLOG$_X beside no table X is the user's.
func keptTableAdvice(name string, desired *schemamodel.Database) string {
	if master, found := strings.CutPrefix(name, "MLOG$_"); found && slices.ContainsFunc(desired.Tables, func(table schemamodel.Table) bool {
		return sqlident.StoredName(platform.Oracle, table.Name) == master
	}) {
		return fmt.Sprintf("Oracle keeps the materialized view log of %s in a table of this name; create the log with "+
			"CREATE MATERIALIZED VIEW LOG ON %s", master, sqlident.Ident(platform.Oracle, master))
	}
	if view, found := strings.CutPrefix(name, "USLOG$_"); found && slices.ContainsFunc(desired.MaterializedViews, func(held schemamodel.MaterializedView) bool {
		return sqlident.StoredName(platform.Oracle, held.Name) == view
	}) {
		return fmt.Sprintf("Oracle keeps the update log of the materialized view %s in a table of this name; "+
			"create the view FOR UPDATE", view)
	}
	if strings.HasPrefix(name, "SYS_IOT_OVER_") || strings.HasPrefix(name, "SYS_IOT_MAP_") {
		return "Oracle keeps rows of an index-organized table in a table of this name; create that table with ORGANIZATION INDEX"
	}
	return ""
}

// holdsTable reports a table of current with the stored name, described or not.
func holdsTable(current *catalog.Database, name string) bool {
	return slices.ContainsFunc(current.Tables, func(table catalog.Table) bool { return table.Name == name }) ||
		slices.ContainsFunc(current.UnreadTables, func(table catalog.UnreadTable) bool { return table.Identity.Name.Source == name })
}
