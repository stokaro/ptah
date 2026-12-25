package sqlschema

import (
	"cmp"
	"fmt"

	"ptah.run/core/ptaherr"
	"ptah.run/internal/parser"
)

// refuseSelectInto refuses the first SELECT ... INTO of the document that
// creates a table the schema would hold, at its INTO. The parser steps over the
// statement, so without the refusal the schema lacks the table and a plan drops
// it, with its rows, from a database the same file built. A temporary table is
// left alone: a schema declares none.
func refuseSelectInto(parsed *parser.Parser, dialect string) error {
	for _, into := range parsed.SelectedInto() {
		if into.Temporary || namesTemporaryTable(dialect, into.Table) {
			continue
		}
		return &positionedRefusal{start: into.Start, err: queryTableRefusal("SELECT ... INTO "+into.Table, into.Table)}
	}
	return nil
}

// namesTemporaryTable reports whether dialect's server makes a table named
// table temporary, as SQL Server does #d and PostgreSQL pg_temp.d.
func namesTemporaryTable(dialect, table string) bool {
	return cmp.Or(temporaryDatabaseRefusal(dialect, "", table, "table"),
		temporarySchemaRefusal(dialect, "", table, "table"), temporaryTableRefusal(dialect, "", table, "table")) != nil
}

// queryTableRefusal is the refusal of statement, which creates table from a
// query. The reader runs no query, so it cannot know the columns the query
// returns, and a plan against the columns it can see would drop the others.
func queryTableRefusal(statement, table string) error {
	return fmt.Errorf("%w: %s takes the columns of %s from a query, so a schema file cannot declare them; "+
		"write the columns of %s out in a CREATE TABLE", ptaherr.ErrUnsupportedFeature, statement, table, table)
}
