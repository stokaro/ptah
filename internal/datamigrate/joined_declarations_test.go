package datamigrate_test

import (
	"context"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/internal/builtintest"
	"ptah.run/internal/datamigrate"
)

// writeSplitRegions declares the rows of regions in two files. secondKey is the
// key the second annotation names.
func writeSplitRegions(c *qt.C, secondKey, first, second string) string {
	c.Helper()
	root := c.TempDir()
	source := `package fixture

//ptah:schema:data table="regions" key="code" file="a.yaml"
//ptah:schema:data table="regions" key="` + secondKey + `" file="b.yaml"
type Region struct {
	//ptah:schema:field name="code" type="TEXT" primary="true"
	Code string

	//ptah:schema:field name="name" type="TEXT" not_null="true"
	Name string
}
`
	c.Assert(os.WriteFile(filepath.Join(root, "schema.go"), []byte(source), 0o600), qt.IsNil)
	c.Assert(os.WriteFile(filepath.Join(root, "a.yaml"), []byte(first), 0o600), qt.IsNil)
	c.Assert(os.WriteFile(filepath.Join(root, "b.yaml"), []byte(second), 0o600), qt.IsNil)
	return root
}

// statementLines returns body without its comment and blank lines.
func statementLines(body string) string {
	kept := strings.Split(body, "\n")
	kept = slices.DeleteFunc(kept, func(line string) bool {
		return strings.TrimSpace(line) == "" || strings.HasPrefix(line, "--")
	})
	return strings.Join(kept, "\n")
}

// TestGenerate_TwoDeclarationsOfOneTable_HappyPath compares the rows of both
// files with the table at once. A comparison per file deletes the rows of the
// other one.
func TestGenerate_TwoDeclarationsOfOneTable_HappyPath(t *testing.T) {
	tests := []struct {
		name string
		live [][2]string
		up   string
		down string
	}{
		{name: "every row is there", live: [][2]string{{"a", "A"}, {"b", "B"}}},
		{
			name: "a row of the second file is missing",
			live: [][2]string{{"a", "A"}},
			up:   `INSERT INTO "regions" ("code", "name") VALUES ('b', 'B');`,
			down: `DELETE FROM "regions" WHERE "code" = 'b';`,
		},
		{
			name: "neither file declares a row",
			live: [][2]string{{"a", "A"}, {"b", "B"}, {"c", "C"}},
			up:   `DELETE FROM "regions" WHERE "code" = 'c';`,
			down: `INSERT INTO "regions" ("code", "name") VALUES ('c', 'C');`,
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			conn := newRegionsConn(t, test.live)
			root := writeSplitRegions(c, "code", "- {code: a, name: A}\n", "- {code: b, name: B}\n")

			up, down, err := datamigrate.Generate(context.Background(), conn,
				datamigrate.Options{Annotations: builtintest.Annotations(), RootDir: root, AllowDestructive: true})

			c.Assert(err, qt.IsNil)
			c.Assert(statementLines(up), qt.Equals, test.up)
			c.Assert(statementLines(down), qt.Equals, test.down)
		})
	}
}

// TestGenerate_TwoDeclarationsOfOneTable_FailurePath refuses two files that
// cannot be one row set, and names both.
func TestGenerate_TwoDeclarationsOfOneTable_FailurePath(t *testing.T) {
	tests := []struct {
		name      string
		secondKey string
		second    string
		wantErr   string
	}{
		{name: "one row in both", secondKey: "code", second: "- {code: a, name: other}\n", wantErr: `(?s).*a\.yaml, b\.yaml: datadiff: desired rows 1 and 2 both declare the key code=a`},
		{name: "different keys", secondKey: "name", second: "- {code: b, name: B}\n", wantErr: `(?s).*a\.yaml.*b\.yaml.*`},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			conn := newRegionsConn(t, [][2]string{{"a", "A"}})
			root := writeSplitRegions(c, test.secondKey, "- {code: a, name: A}\n", test.second)

			up, down, err := datamigrate.Generate(context.Background(), conn,
				datamigrate.Options{Annotations: builtintest.Annotations(), RootDir: root, AllowDestructive: true})

			c.Assert(err, qt.ErrorMatches, test.wantErr)
			c.Assert(up, qt.Equals, "")
			c.Assert(down, qt.Equals, "")
		})
	}
}
