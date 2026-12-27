package mysql

import (
	"cmp"
	"context"
	"fmt"

	"ptah.run/catalog"
	"ptah.run/internal/readscope"
)

// systemVersionedTableType is the TABLE_TYPE information_schema.TABLES
// reports for a MariaDB table created or altered WITH SYSTEM VERSIONING.
const systemVersionedTableType = "SYSTEM VERSIONED"

// settleSystemVersionedTables refuses a read that keeps a system-versioned
// table, naming the table and the attribute. A read that only reports
// ([readscope.Report]) refuses nothing, and gets a note for each table.
//
// Ptah does not model MariaDB system versioning: no declaration can state it,
// and SQL written from a read would create the table without its history. The
// table's columns, keys and indexes are read like any other, so the table is
// listed rather than left out: a run whose --exclude or --include selectors
// leave it out ([readscope.Settle]) then drops it with its keys after the read,
// and the rest of the database reads. Without the listing its primary key
// stays behind with no table to belong to, and every read of the database
// fails on that key instead.
//
// current is the database the selectors read an unqualified name in, as in
// [Reader.readIndexBlockSizes]. A run that reads no tables refuses nothing.
func settleSystemVersionedTables(
	ctx context.Context, dialect, database, current string, tables []catalog.Table,
) ([]catalog.UnmodeledObject, error) {
	if !readscope.Needs(ctx, readscope.Tables) {
		return nil, nil
	}
	read := readscope.Read{Dialect: dialect, Current: current}
	// A run on one database counts a selector's parts from that database.
	qualifier := ""
	if current != database {
		qualifier = database + "."
	}
	var partials []readscope.Partial
	for _, table := range tables {
		object := readscope.Object{Kind: readscope.Tables, Schema: cmp.Or(table.Schema, database), Name: table.Name}
		read.Objects = append(read.Objects, object)
		if table.Type == systemVersionedTableType {
			partials = append(partials, readscope.Partial{
				Object: object, Subject: fmt.Sprintf("table %q", database+"."+table.Name),
				States: "is system-versioned (WITH SYSTEM VERSIONING), which Ptah does not model", Selectors: []string{qualifier + table.Name},
			})
		}
	}
	noted, err := readscope.Settle(ctx, read, partials)
	if err != nil {
		return nil, err
	}
	var notes []catalog.UnmodeledObject
	for _, partial := range noted {
		notes = append(notes, catalog.UnmodeledObject{
			Kind: "system versioning", Name: partial.Object.Name, Table: partial.Object.Name, Reason: "the table " + partial.States,
		})
	}
	return notes, nil
}
