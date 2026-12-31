package schema_test

import (
	"os"
	"path/filepath"
	"strings"
	"testing"

	qt "github.com/frankban/quicktest"
)

// partitionSchema declares a partition of a table with a key of its own, and a
// partition of a table that nothing declares.
const partitionSchema = `CREATE TABLE p (id int, at date, note text, PRIMARY KEY (id, at)) PARTITION BY RANGE (at);
CREATE TABLE p1 PARTITION OF p FOR VALUES FROM ('2026-01-01') TO ('2027-01-01');
CREATE TABLE lone PARTITION OF elsewhere FOR VALUES FROM ('2026-01-01') TO ('2027-01-01');
`

// TestSchemaExportDocumentsTheColumnsOfAPartition leaves the parent out of the
// document, so a column on the page can only be one of the partition.
func TestSchemaExportDocumentsTheColumnsOfAPartition(t *testing.T) {
	tests := []struct {
		target string
		want   []string
	}{
		{
			target: "markdown",
			want: []string{
				"## lone\n", "## p1\n",
				"| id | int | no | — | PK | — |\n| at | date | no | — | PK | — |\n| note | text | yes | — | — | — |\n",
			},
		},
		{
			target: "html",
			want: []string{
				`<h3>lone</h3></div><div class="empty">This table declares no columns.</div>`,
				`<td class="name">id</td>`, `<td class="name">at</td>`, `<td class="name">note</td>`,
			},
		},
	}
	for _, test := range tests {
		t.Run(test.target, func(t *testing.T) {
			c := qt.New(t)
			path := filepath.Join(t.TempDir(), "schema.sql")
			c.Assert(os.WriteFile(path, []byte(partitionSchema), 0o600), qt.IsNil)

			stdout, stderr, err := runSchemaExport("--to", test.target,
				"--schema-file", path, "--dialect", "postgres", "--exclude-tables", "p")

			c.Assert(err, qt.IsNil, qt.Commentf("stderr:\n%s", stderr))
			for _, want := range test.want {
				c.Assert(strings.Count(stdout, want), qt.Equals, 1, qt.Commentf("want %q in:\n%s", want, stdout))
			}
		})
	}
}
