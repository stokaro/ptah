package sqllint_test

import (
	"fmt"
	"strings"
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/internal/builtintest"
	"ptah.run/internal/sqllint"
)

func TestLintSource_SeedPositions(t *testing.T) {
	c := qt.New(t)
	source := sqllint.Source{SQL: "INSERT INTO t VALUES (1);\r\n/*é*/ INSERT INTO t VALUES (2);\r INSERT INTO t VALUES (3);\n"}
	findings, err := sqllint.LintSource(c.Context(), source, sqllint.Options{SQL: builtintest.Runtime().SQL(), Dialect: "postgres"})
	c.Assert(err, qt.IsNil)
	c.Assert(findings, qt.HasLen, 3)
	c.Assert(findings[0].Line, qt.Equals, 1)
	c.Assert(findings[0].Column, qt.Equals, 1)
	c.Assert(findings[1].Line, qt.Equals, 2)
	c.Assert(findings[1].Column, qt.Equals, 7)
	c.Assert(findings[2].Line, qt.Equals, 3)
	c.Assert(findings[2].Column, qt.Equals, 2)
}

func BenchmarkLintSourceSeed(b *testing.B) {
	for _, size := range []int{1000, 2000, 4000} {
		b.Run(fmt.Sprint(size), func(b *testing.B) {
			source := sqllint.Source{SQL: strings.Repeat("INSERT INTO items (id, name, note) VALUES (10, 'name 10', 'some longer text; with a semicolon 10');\n", size)}
			options := sqllint.Options{SQL: builtintest.Runtime().SQL(), Dialect: "postgres"}
			for b.Loop() {
				if _, err := sqllint.LintSource(b.Context(), source, options); err != nil {
					b.Fatal(err)
				}
			}
		})
	}
}
