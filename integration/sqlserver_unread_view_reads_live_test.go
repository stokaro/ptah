//go:build integration

package integration_test

import (
	"net/url"
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/catalog"
)

// TestSQLServerReadOfWhatAnEncryptedViewReads_HappyPath reads a database
// holding dbo.t and the encrypted view dbo.ve over t.id and t.n, as a member
// of db_owner and as a login that may only select from both. The server
// answers the owner the view's columns, and the read records them as the
// whole of what the view reads. It answers the other login no records and no
// error, and the read records that what the view reads is not known: a view
// selects something, so no records is not a view that reads nothing. Taken as
// an answer, the empty records let a drop of t.n pass with no finding. Either
// read names the database it is of.
func TestSQLServerReadOfWhatAnEncryptedViewReads_HappyPath(t *testing.T) {
	tests := []struct {
		name  string
		login []string
		reads []catalog.UnreadViewRead
		known bool
	}{
		{name: "db_owner", login: []string{"ALTER ROLE db_owner ADD MEMBER [%[1]s]"}, known: true,
			reads: []catalog.UnreadViewRead{{Table: "t", Column: "id"}, {Table: "t", Column: "n"}}},
		{name: "SELECT only", login: []string{"GRANT SELECT ON dbo.ve TO [%[1]s]", "GRANT SELECT ON dbo.t TO [%[1]s]"}},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			database := sqlServerTableOf(c, sqlServerEncryptedViewSetup...)
			reader := sqlServerLogin(c, database, "", test.login...)

			read, err := connectDevDialect(c, reader).Reader().ReadSchemaContext(c.Context())

			c.Assert(err, qt.IsNil)
			parsed, err := url.Parse(database)
			c.Assert(err, qt.IsNil)
			c.Assert(read.ConnectedDatabase, qt.Equals, parsed.Query().Get("database"))
			c.Assert(read.UnreadViews, qt.DeepEquals, []catalog.UnreadView{{
				Schema: "dbo", Name: "ve", Reason: "it is created WITH ENCRYPTION, and the server answers no definition of it",
				Reads: test.reads, ReadsKnown: test.known,
			}})
		})
	}
}
