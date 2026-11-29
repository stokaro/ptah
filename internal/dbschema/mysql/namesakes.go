package mysql

import (
	"cmp"
	"context"

	"ptah.run/catalog"
	"ptah.run/internal/mysqlname"
	"ptah.run/internal/readscope"
)

// SetNameFolding says how the server compares database and table names, as
// [catalog.ServerInfo.NameFolding] records it. On a server that folds names a
// read refuses two databases, or two tables, views or sequences of one
// database, that the server holds apart and reads as one name, where the run
// keeps both after its selection; see [mysqlname.FoldedNamesakeError]. Any
// other value reads what the catalog lists.
func (r *Reader) SetNameFolding(folding catalog.NameFolding) {
	r.folding = folding
}

// databaseProbe is a table name no server holds: MySQL and MariaDB refuse a
// name that holds U+0000. One in each database asks the run's selectors
// whether they keep that database at all, an empty one included.
const databaseProbe = "\x00"

// refuseNamesakes refuses a read of a server that folds names where the read
// describes two names the server holds apart and reads as one, and the run
// keeps both. The server answers a lookup of either name with the rows of the
// lowered one and a scan with the rows of both, so a description of either is
// not the server's: on MariaDB 12.3.3 restarted with lower_case_table_names=1
// over the tables T and t, `schema inspect` described T with the columns of t,
// and the primary key of both as (id, id). The databases of a whole-server
// read are compared first, then every relation qualified with its database.
//
// A name the run's selectors leave out is not compared ([readscope.Keeps]):
// with --include 'plain.*' or --exclude naming both databases, neither is
// described to anything, and a read that leaves the pair out plans nothing
// for it. Without a selector every name counts.
func (r *Reader) refuseNamesakes(ctx context.Context, dialect string, read *catalog.Database) error {
	if r.folding != catalog.NameFoldingFolds {
		return nil
	}
	databases, relations := keptNames(ctx, dialect, read)
	if names := mysqlname.HeldNamesakes(databases); names != nil {
		return &mysqlname.FoldedNamesakeError{Names: names}
	}
	if names := mysqlname.HeldNamesakes(relations); names != nil {
		return &mysqlname.FoldedNamesakeError{Names: names}
	}
	return nil
}

// keptNames are the databases of read and its tables, views and sequences,
// each qualified with its database, that the run keeps. A database is kept
// where its probe or any relation in it is. A sequence is asked about as a
// table, which MariaDB makes it.
func keptNames(ctx context.Context, dialect string, read *catalog.Database) (databases, relations []string) {
	scope := readscope.Read{Dialect: dialect, Current: read.CurrentDatabase, FoldsNames: true}
	ask := func(kind readscope.Kind, schema, name string) {
		scope.Objects = append(scope.Objects, readscope.Object{Kind: kind, Schema: cmp.Or(schema, read.CurrentDatabase), Name: name})
	}
	for _, schema := range read.Schemas {
		ask(readscope.Tables, schema.Name, databaseProbe)
	}
	for _, table := range read.Tables {
		ask(readscope.Tables, table.Schema, table.Name)
	}
	for _, view := range read.Views {
		ask(readscope.Views, view.Schema, view.Name)
	}
	for _, sequence := range read.Sequences {
		ask(readscope.Tables, sequence.Schema, sequence.Name)
	}
	kept := readscope.Keeps(ctx, scope)
	keptDatabase := make(map[string]bool)
	for index, object := range scope.Objects {
		if !kept[index] {
			continue
		}
		keptDatabase[object.Schema] = true
		if object.Name != databaseProbe {
			relations = append(relations, catalog.QualifyTableName(object.Schema, object.Name))
		}
	}
	for _, schema := range read.Schemas {
		if keptDatabase[schema.Name] {
			databases = append(databases, schema.Name)
		}
	}
	return databases, relations
}
