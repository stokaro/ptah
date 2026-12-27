package atlasschema

import (
	"fmt"
	"slices"
	"strings"

	"ptah.run/catalog"
	"ptah.run/internal/chengine"
	"ptah.run/internal/chsecret"
	"ptah.run/internal/lexer"
	"ptah.run/internal/revisiontable"
)

// withoutUnusedTables returns current, the target a rehearsal recreates on a dev
// database, without the tables and views the rehearsal has no use for and may not
// be able to create: a table the reader keeps where no schema declares it
// ([catalog.Table.KeptUndeclared]), such as one on Distributed or Kafka, and a view
// whose query the server returns with a secret hidden. executed is what the dev
// database runs. An object it names stays, and so does a table a view that stays
// reads.
//
// Left in, a table that the plan does not touch stops the rehearsal: the guard
// refuses an engine that reaches another server, and a table on PostgreSQL would
// be created with the text the server shows for its password. Such an object that
// the plan names is refused, with the way to leave it out.
//
// Only ClickHouse reads such objects, so the names are read by its rules.
func withoutUnusedTables(current *catalog.Database, executed []string) (*catalog.Database, error) {
	if current == nil {
		return nil, nil
	}
	hidden := make(map[string]bool)
	for _, object := range chsecret.HiddenIn(current) {
		hidden[object.Name] = true
	}
	kept := func(table catalog.Table) bool { return table.KeptUndeclared != "" }
	if len(hidden) == 0 && !slices.ContainsFunc(current.Tables, kept) {
		return current, nil
	}
	named := make(map[string]bool)
	for _, statement := range executed {
		nameAll(named, statement)
	}
	result := *current
	result.Views = slices.DeleteFunc(slices.Clone(current.Views), func(view catalog.View) bool {
		return hidden["view "+catalog.QualifyTableName(view.Schema, view.Name)] && !named[view.Name]
	})
	result.MatViews = slices.DeleteFunc(slices.Clone(current.MatViews), func(view catalog.MaterializedView) bool {
		return hidden["materialized view "+catalog.QualifyTableName(view.Schema, view.Name)] && !named[view.Name]
	})
	for _, view := range result.Views {
		if hidden["view "+catalog.QualifyTableName(view.Schema, view.Name)] {
			return nil, unrehearsable("view", view.Name)
		}
		nameAll(named, view.Body)
	}
	for _, view := range result.MatViews {
		if hidden["materialized view "+catalog.QualifyTableName(view.Schema, view.Name)] {
			return nil, unrehearsable("materialized view", view.Name)
		}
		nameAll(named, view.Body)
	}
	unused := make(map[string]bool)
	for _, table := range current.Tables {
		switch {
		case !kept(table):
		case !named[table.Name]:
			unused[table.Name] = true
		case hidden["table "+catalog.QualifyTableName(table.Schema, table.Name)]:
			return nil, unrehearsable("table", table.Name)
		}
	}
	return revisiontable.WithoutTables(&result, func(table string) bool { return unused[table] }), nil
}

// nameAll adds every name sql holds to names.
func nameAll(names map[string]bool, sql string) {
	for _, token := range chengine.Tokens(sql) {
		if token.Type == lexer.TokenIdentifier {
			names[strings.Trim(token.Value, "`\"")] = true
		}
	}
}

func unrehearsable(kind, name string) error {
	return fmt.Errorf("the plan names the %s %s, whose definition holds a secret that the server hides, so it cannot be created on the dev database; "+
		"leave it out of the run with --exclude %s", kind, name, name)
}

// excludeHint is the way out of a refused baseline statement that creates a table
// current keeps where no schema declares it, or "".
func excludeHint(current *catalog.Database, statement string) string {
	if current == nil {
		return ""
	}
	names := make(map[string]bool)
	nameAll(names, strings.SplitN(statement, "(", 2)[0])
	for _, table := range current.Tables {
		if table.KeptUndeclared != "" && names[table.Name] {
			return "; leave the table out of the run with --exclude " + table.Name
		}
	}
	return ""
}
