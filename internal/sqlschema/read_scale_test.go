package sqlschema_test

import (
	"fmt"
	"strings"
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/core/sqlutil"
	"ptah.run/internal/parser"
	"ptah.run/internal/sqlschema"
)

// BenchmarkSQLDocument measures the whole reader except for the cases that
// isolate statement splitting and parsing.
func BenchmarkSQLDocument(b *testing.B) {
	for _, n := range []int{100, 200} {
		var tables, procedures, checks, pg, indexes strings.Builder
		for i := range n {
			fmt.Fprintf(&tables, "CREATE TABLE t%d (id int NOT NULL, a nvarchar(50), b nvarchar(50), c int, d int, f decimal(10,2))\nGO\n", i)
			fmt.Fprintf(&procedures, "CREATE PROCEDURE dbo.p%d AS BEGIN SELECT 1; UPDATE dbo.t SET a=1 WHERE id=2; END;\n", i)
			fmt.Fprintf(&checks, "CREATE TABLE t%d (id BIGINT NOT NULL PRIMARY KEY, a INT NOT NULL CHECK (a > 0), b INT NOT NULL, CHECK (b > a));\n", i)
			fmt.Fprintf(&pg, "CREATE TABLE public.t%d (id bigint NOT NULL, c0 text, c1 text, c2 text, c3 text, c4 text, c5 text, c6 text, c7 text);\n", i)
			fmt.Fprintf(&indexes, "CREATE TABLE t%[1]d (id int PRIMARY KEY,a int,b int); CREATE INDEX t%[1]d_a ON t%[1]d(a); CREATE INDEX t%[1]d_b ON t%[1]d(b);\n", i)
		}
		for i := range n {
			fmt.Fprintf(&pg, "ALTER TABLE ONLY public.t%[1]d ADD CONSTRAINT t%[1]d_pkey PRIMARY KEY (id);\n", i)
		}
		for i := range n {
			fmt.Fprintf(&pg, "ALTER TABLE public.t%d ADD COLUMN z int;\n", i)
		}
		fmt.Fprintf(&indexes, "DROP INDEX t%d_a;", n-1)
		b.Run(fmt.Sprintf("GO/%d", n), func(b *testing.B) {
			for b.Loop() {
				_, err := parser.NewParser(tables.String(), parser.WithDialect("sqlserver")).Parse()
				if err != nil {
					b.Fatal(err)
				}
			}
		})
		b.Run(fmt.Sprintf("Routines/%d", n), func(b *testing.B) {
			for b.Loop() {
				if got := len(sqlutil.SplitStatementsWithCommentsForDialect(procedures.String(), "sqlserver")); got != n {
					b.Fatalf("split into %d pieces, want %d", got, n)
				}
			}
		})
		for _, test := range []struct{ name, dialect, text string }{
			{"Checks", "sqlserver", checks.String()},
			{"Index", "postgres", indexes.String()},
			{"Alter", "postgres", pg.String()},
			{"Alter", "mysql", pg.String()},
			{"Alter", "sqlite", pg.String()},
		} {
			b.Run(fmt.Sprintf("%s/%s/%d", test.name, test.dialect, n), func(b *testing.B) {
				input := []byte(test.text)
				for b.Loop() {
					db, _, err := sqlschema.Read(input, test.dialect)
					if err != nil {
						b.Fatal(err)
					}
					if len(db.Tables) != n {
						b.Fatalf("read %d tables, want %d", len(db.Tables), n)
					}
				}
			})
		}
	}
}

func TestReadManySQLServerBatches(t *testing.T) {
	c := qt.New(t)
	const count = 4000
	var input strings.Builder
	for i := range count {
		fmt.Fprintf(&input, "CREATE TABLE t%d (id int NOT NULL, a nvarchar(50), b nvarchar(50), c int, d int, f decimal(10,2))\nGO\n", i)
	}
	statements, err := parser.NewParser(input.String(), parser.WithDialect("sqlserver")).Parse()
	c.Assert(err, qt.IsNil)
	c.Assert(statements.Statements, qt.HasLen, count)
}
