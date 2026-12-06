package mysql

import (
	"cmp"
	"context"
	"fmt"

	"ptah.run/catalog"
	"ptah.run/core/ptaherr"
	"ptah.run/internal/readscope"
)

// systemVersionedTableType is the TABLE_TYPE information_schema.TABLES
// reports for a MariaDB table created or altered WITH SYSTEM VERSIONING.
const systemVersionedTableType = "SYSTEM VERSIONED"

// refuseSystemVersionedTables refuses a read that keeps a system-versioned
// table, naming the table and the attribute.
//
// Ptah does not model MariaDB system versioning: no declaration can state it,
// and SQL written from a read would create the table without its history. The
// table's columns, keys and indexes are read like any other, so the table is
// listed rather than left out: a run whose --exclude or --include selectors
// leave it out ([readscope.Keeps]) then drops it with its keys after the read,
// and the rest of the database reads. Without the listing its primary key
// stays behind with no table to belong to, and every read of the database
// fails on that key instead.
//
// current is the database the selectors read an unqualified name in, as in
// [Reader.readIndexBlockSizes]. A run that reads no tables refuses nothing.
func refuseSystemVersionedTables(ctx context.Context, dialect, database, current string, tables []catalog.Table) error {
	if !readscope.Needs(ctx, readscope.Tables) {
		return nil
	}
	scope := readscope.Read{Dialect: dialect, Current: current}
	var versioned []string
	for _, table := range tables {
		if table.Type == systemVersionedTableType {
			versioned = append(versioned, table.Name)
			scope.Objects = append(scope.Objects, readscope.Object{
				Kind: readscope.Tables, Schema: cmp.Or(table.Schema, database), Name: table.Name,
			})
		}
	}
	for position, kept := range readscope.Keeps(ctx, scope) {
		if kept {
			return fmt.Errorf("%w: table %q is system-versioned (WITH SYSTEM VERSIONING), which Ptah does not model; "+
				"leave the table out of the run with --exclude", ptaherr.ErrUnsupportedFeature, database+"."+versioned[position])
		}
	}
	return nil
}
