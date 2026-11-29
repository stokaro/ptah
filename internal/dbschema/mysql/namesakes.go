package mysql

import (
	"cmp"

	"ptah.run/catalog"
	"ptah.run/internal/mysqlname"
)

// SetNameFolding says how the server compares database and table names, as
// [catalog.ServerInfo.NameFolding] records it. On a server that folds names a
// read refuses two databases, or two tables, views or sequences of one
// database, that the server holds apart and reads as one name; see
// [mysqlname.FoldedNamesakeError]. Any other value reads what the catalog
// lists.
func (r *Reader) SetNameFolding(folding catalog.NameFolding) {
	r.folding = folding
}

// refuseNamesakes refuses a read of a server that folds names where the read
// describes two names the server holds apart and reads as one. The server
// answers a lookup of either name with the rows of the lowered one and a scan
// with the rows of both, so a description of either is not the server's: on
// MariaDB 12.3.3 restarted with lower_case_table_names=1 over the tables T and
// t, `schema inspect` described T with the columns of t, and the primary key
// of both as (id, id). The databases of a whole-server read are compared
// first, then every relation qualified with its database.
func (r *Reader) refuseNamesakes(read *catalog.Database) error {
	if r.folding != catalog.NameFoldingFolds {
		return nil
	}
	databases := make([]string, 0, len(read.Schemas))
	for _, schema := range read.Schemas {
		databases = append(databases, schema.Name)
	}
	if names := mysqlname.HeldNamesakes(databases); names != nil {
		return &mysqlname.FoldedNamesakeError{Names: names}
	}
	var relations []string
	qualify := func(schema, name string) {
		relations = append(relations, catalog.QualifyTableName(cmp.Or(schema, read.CurrentDatabase), name))
	}
	for _, table := range read.Tables {
		qualify(table.Schema, table.Name)
	}
	for _, view := range read.Views {
		qualify(view.Schema, view.Name)
	}
	for _, sequence := range read.Sequences {
		qualify(sequence.Schema, sequence.Name)
	}
	if names := mysqlname.HeldNamesakes(relations); names != nil {
		return &mysqlname.FoldedNamesakeError{Names: names}
	}
	return nil
}
