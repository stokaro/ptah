package lint_test

import (
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/internal/builtintest"
	"ptah.run/migration/lint"
)

// lintPair lints one up/down pair and returns the rule code and file basename
// of every finding, so a row can say which direction a hazard was reported in.
func lintPair(c *qt.C, upSQL, downSQL string) []string {
	c.Helper()
	fsys := fixture(map[string]string{
		"0000000001_x.up.sql":   upSQL,
		"0000000001_x.down.sql": downSQL,
	})
	findings, err := lint.LintFS(c.Context(), builtintest.Runtime(), fsys, lint.Options{Dialect: "postgres"})
	c.Assert(err, qt.IsNil)
	located := make([]string, 0, len(findings))
	for _, finding := range findings {
		located = append(located, finding.Rule+" "+finding.File)
	}
	return located
}

// TestLintFS_DownDirectionHazards pins which rules read the rollback half.
//
// Statement rules were confined to up files, so the blocking DROP INDEX that a
// rollback is normally made of -- including the one Ptah generates itself
// whenever the forward statement was not a concurrent build -- was reported as
// clean (stokaro/ptah#997). locking/drop-index now opts in, and the opt-in is what is under
// test: the second row is the discriminating control. An implementation that
// simply ran every statement rule on every file would report locking/create-index for the
// down file's CREATE INDEX, and the row would fail. transaction/explicit-transaction reads the rollback
// half in the third row because the migrator refuses transaction control in a
// down body as it does in an up body.
func TestLintFS_DownDirectionHazards(t *testing.T) {
	tests := []struct {
		name string
		up   string
		down string
		want []string
	}{
		{
			name: "both directions need autocommit",
			up:   "VACUUM orders;\n", down: "REINDEX INDEX CONCURRENTLY orders_total;\n",
			want: []string{"transaction/requires-autocommit 0000000001_x.down.sql", "transaction/requires-autocommit 0000000001_x.up.sql"},
		},
		{
			name: "no transaction in either direction",
			up:   "-- +ptah no_transaction\nVACUUM orders;\n", down: "-- +ptah no_transaction\nREINDEX INDEX CONCURRENTLY orders_total;\n",
			want: make([]string, 0),
		},
		{
			name: "an enum change outside a transaction",
			up:   "-- +ptah no_transaction\nALTER TYPE status ADD VALUE 'paid';\n", down: "SELECT 1;\n",
			want: make([]string, 0),
		},
		{
			name: "an enum change in a transaction",
			up:   "ALTER TYPE status ADD VALUE 'paid';\n", down: "SELECT 1;\n",
			want: []string{"transaction/add-enum-value 0000000001_x.up.sql"},
		},
		{
			name: "a type change warns on the up migration only",
			up:   "ALTER TABLE t ALTER COLUMN c TYPE bigint;\n",
			down: "ALTER TABLE t ALTER COLUMN c TYPE integer;\n",
			want: []string{"data-dependent/alter-column-type 0000000001_x.up.sql"},
		},
		{
			name: "blocking drop is reported in either direction",
			up:   "CREATE INDEX CONCURRENTLY idx ON t (id);\n",
			down: "DROP INDEX idx;\n",
			want: []string{
				"locking/drop-index 0000000001_x.down.sql",
				"transaction/concurrent-index 0000000001_x.up.sql",
			},
		},
		{
			name: "a rule that did not opt in stays silent on the down file",
			up:   "ALTER TABLE t ADD COLUMN c INT;\n",
			down: "CREATE INDEX idx ON t (id);\n",
			want: make([]string, 0),
		},
		{
			name: "transaction control in the rollback is reported because the migrator refuses it",
			up:   "ALTER TABLE t ADD COLUMN c INT;\n",
			down: "BEGIN;\nALTER TABLE t DROP COLUMN c;\nCOMMIT;\n",
			want: []string{"transaction/explicit-transaction 0000000001_x.down.sql"},
		},
		{
			name: "a concurrent rollback without the marker cannot execute",
			up:   "-- +ptah no_transaction\nCREATE INDEX CONCURRENTLY idx ON t (id);\n",
			down: "DROP INDEX CONCURRENTLY idx;\n",
			want: []string{"transaction/concurrent-index 0000000001_x.down.sql"},
		},
		{
			name: "the marker exempts the rollback Ptah generates",
			up:   "-- +ptah no_transaction\nCREATE INDEX CONCURRENTLY idx ON t (id);\n",
			down: "-- +ptah no_transaction\nDROP INDEX CONCURRENTLY idx;\n",
			want: make([]string, 0),
		},
		{
			name: "a rollback mixing autocommit and transactional DDL is reported",
			up:   "ALTER TABLE t ADD COLUMN c INT;\n",
			down: "DROP INDEX CONCURRENTLY idx;\nALTER TABLE t DROP COLUMN c;\n",
			want: []string{
				"transaction/concurrent-index 0000000001_x.down.sql",
				"transaction/mixed-statements 0000000001_x.down.sql",
			},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			c := qt.New(t)

			got := lintPair(c, tt.up, tt.down)

			c.Assert(got, qt.DeepEquals, tt.want)
		})
	}
}
