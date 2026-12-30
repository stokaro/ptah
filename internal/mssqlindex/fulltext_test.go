package mssqlindex_test

import (
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/internal/mssqlindex"
)

func TestFulltextQuoted(t *testing.T) {
	c := qt.New(t)
	catalog, i, err := mssqlindex.Parse("CREATE FULLTEXT INDEX ON [dbo].[document] ([body], [note]) KEY INDEX [d_pk] ON [main];")
	c.Assert(err, qt.IsNil)
	c.Assert(catalog, qt.IsNil)
	c.Assert(i.Schema, qt.Equals, "dbo")
	c.Assert(i.Table, qt.Equals, "document")
	c.Assert(i.Columns, qt.DeepEquals, []string{"body", "note"})
	c.Assert(i.Key, qt.Equals, "d_pk")
	c.Assert(i.Catalog, qt.Equals, "main")
	_, _, err = mssqlindex.Parse("CREATE FULLTEXT INDEX ON dbo.documents (t);")
	c.Assert(err, qt.ErrorMatches, ".*KEY INDEX.*")
}
