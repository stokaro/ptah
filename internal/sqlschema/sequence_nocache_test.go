package sqlschema_test

import (
	"strings"
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/catalog"
	"ptah.run/core/ast"
	"ptah.run/core/platform"
	"ptah.run/core/schemamodel"
	"ptah.run/engine/builtin"
	"ptah.run/internal/builtintest"

	"ptah.run/internal/parser"
	"ptah.run/internal/sqlschema"
	"ptah.run/migration/schemadiff"
)

// An Oracle NOCACHE is a cache of 0, which is how USER_SEQUENCES reports it and
// how the Oracle renderer writes a cache of 0 back, so a file `schema inspect`
// wrote reads as the sequence it read.
func TestRead_SequenceNoCache_HappyPath(t *testing.T) {
	c := qt.New(t)

	database, _, err := sqlschema.Read([]byte("CREATE SEQUENCE s START WITH 1 NOCACHE;"), platform.Oracle)

	c.Assert(err, qt.IsNil)
	c.Assert(database.Sequences, qt.HasLen, 1)
	c.Assert(database.Sequences[0].Cache, qt.IsNotNil)
	c.Assert(*database.Sequences[0].Cache, qt.Equals, int64(0))
}

// PostgreSQL has no NOCACHE, and a file for it that writes one is refused
// rather than read as a cache it cannot create.
func TestRead_SequenceNoCache_FailurePath(t *testing.T) {
	c := qt.New(t)

	database, _, err := sqlschema.Read([]byte("CREATE SEQUENCE s NOCACHE;"), platform.Postgres)

	c.Assert(err, qt.ErrorMatches, `(?s).*unsupported CREATE SEQUENCE option: NOCACHE.*`)
	c.Assert(database, qt.DeepEquals, schemamodel.Database{})
}

func TestRead_SequenceOptionsRoundTrip(t *testing.T) {
	for _, row := range []struct{ dialect, sql, want string }{
		{platform.SQLServer, "CREATE SEQUENCE [a.b].[s.1] START WITH 1 NO CACHE;", "[a.b].[s.1] START WITH 1 NO CACHE"},
		{platform.SQLServer, "CREATE SEQUENCE [a.b].[s1] START WITH 1 NO CACHE;", "[a.b].[s1] START WITH 1 NO CACHE"},
		{platform.MariaDB, "CREATE SEQUENCE `my.seq` NOMINVALUE NOMAXVALUE NOCYCLE NOCACHE;", "`my.seq` CACHE 0"},
		{platform.Oracle, "CREATE SEQUENCE s NOCYCLE NOORDER NOCACHE;", "NOCACHE"},
	} {
		t.Run(row.dialect, func(t *testing.T) {
			c := qt.New(t)
			db := readModel(c, row.dialect, row.sql)
			c.Assert(db.Sequences, qt.HasLen, 1)
			seq := db.Sequences[0]
			c.Assert(seq.Cache, qt.DeepEquals, new(int64(0)))
			c.Assert(seq.Cycle, qt.IsFalse)
			statements, err := builtin.GetOrderedCreateStatements(&db, row.dialect)
			c.Assert(err, qt.IsNil)
			sql := strings.Join(statements, "\n")
			c.Assert(sql, qt.Contains, row.want)
			again := readModel(c, row.dialect, sql)
			c.Assert(again.Sequences, qt.DeepEquals, db.Sequences)
		})
	}
}

func TestRead_DottedSequenceName(t *testing.T) {
	for _, row := range []struct{ dialect, name, schema, leaf string }{
		{platform.SQLServer, "[a.b].[s1]", "a.b", "s1"},
		{platform.MariaDB, "`my.seq`", "", "my.seq"},
	} {
		t.Run(row.dialect, func(t *testing.T) {
			c := qt.New(t)
			sql := "CREATE SEQUENCE " + row.name + " START WITH 1;"
			db := readModel(c, row.dialect, sql)
			c.Assert(db.Sequences, qt.HasLen, 1)
			c.Assert(db.Sequences[0].Name, qt.Equals, row.leaf)
			c.Assert(db.Sequences[0].Schema, qt.Equals, row.schema)
			list, err := parser.NewParser("DROP SEQUENCE "+row.name+";", parser.WithDialect(row.dialect), parser.WithSQL(builtintest.Runtime().SQL())).Parse()
			c.Assert(err, qt.IsNil)
			c.Assert(list.Statements, qt.HasLen, 1)
			node, ok := list.Statements[0].(*ast.DropSequenceNode)
			c.Assert(ok, qt.IsTrue)
			c.Assert(strings.Trim(node.Name, "[]`"), qt.Equals, row.leaf)
			c.Assert(strings.Trim(node.Schema, "[]`"), qt.Equals, row.schema)
		})
	}
}

func TestRead_PostgresSequenceAliases(t *testing.T) {
	for _, row := range []struct{ alias, canonical, changed string }{{"int", "integer", "bigint"}, {"int2", "smallint", "integer"}, {"int4", "integer", "smallint"}, {"int8", "bigint", "integer"}} {
		t.Run(row.alias, func(t *testing.T) {
			c := qt.New(t)
			db := readModel(c, platform.Postgres, "CREATE SEQUENCE s AS "+row.alias+";")
			held := &catalog.Database{Sequences: []catalog.Sequence{{Name: "s", DataType: row.canonical}}}
			diff, err := schemadiff.CompareWithDialect(t.Context(), &db, held, platform.Postgres, builtintest.Runtime())
			c.Assert(err, qt.IsNil)
			c.Assert(diff.SequencesModified, qt.HasLen, 0)
			held.Sequences[0].DataType = row.changed
			diff, err = schemadiff.CompareWithDialect(t.Context(), &db, held, platform.Postgres, builtintest.Runtime())
			c.Assert(err, qt.IsNil)
			c.Assert(diff.SequencesModified, qt.HasLen, 1)
		})
	}
}
