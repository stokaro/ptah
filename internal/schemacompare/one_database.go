package schemacompare

import (
	"ptah.run/internal/mysqlname"
	"ptah.run/internal/schemascope"
	"ptah.run/internal/schemastate"
)

// refuseOutsideComparedDatabase is [schemascope.RefuseOutsideDatabase] for a diff: a side
// read from one database limits a document or a replayed directory on the
// other side.
//
// A side records no answer to whether its server folds database names, so the
// database a document qualifies a name with is compared as bytes. That refuses
// FA.items beside a side read from fa even on a server that folds names, which
// is the stricter answer: the refusal never admits a name the comparison would
// key apart from the database it read.
func refuseOutsideComparedDatabase(dialect string, from, to schemastate.State) error {
	var bytes mysqlname.Names
	if limitsToOneDatabase(from) && to.Kind != schemastate.KindDatabase {
		return schemascope.RefuseOutsideDatabase(dialect, from.DefaultSchema, bytes, "--from", to.Schema)
	}
	if limitsToOneDatabase(to) && from.Kind != schemastate.KindDatabase {
		return schemascope.RefuseOutsideDatabase(dialect, to.DefaultSchema, bytes, "--to", from.Schema)
	}
	return nil
}

// limitsToOneDatabase reports a side read from one database.
func limitsToOneDatabase(state schemastate.State) bool {
	return state.Kind == schemastate.KindDatabase && !state.WholeServer
}
