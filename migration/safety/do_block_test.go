package safety_test

import (
	"testing"

	qt "github.com/frankban/quicktest"
	"github.com/go-extras/go-kit/must"

	"ptah.run/engine/builtin"
	"ptah.run/migration/safety"
)

// TestAssessSQL_RatesEveryStatementADOBlockRuns rates a DO block by the
// statements the server runs from its body. Of text the block builds when it
// runs only what its literals say it removes counts.
func TestAssessSQL_RatesEveryStatementADOBlockRuns(t *testing.T) {
	const safe = "nothing Ptah reads in the statement removes data or tightens a constraint"
	for _, test := range []struct {
		name      string
		statement string
		severity  safety.Severity
		reason    string
	}{
		{name: "DROP TABLE", statement: "DO $$ BEGIN DROP TABLE users; END $$", severity: safety.Destructive, reason: dropTableReason},
		{name: "TRUNCATE after a harmless statement", statement: "DO $$ BEGIN SELECT 1 INTO n; TRUNCATE users; END $$", severity: safety.Destructive, reason: truncateReason},
		{name: "DELETE in the literal of an EXECUTE", statement: "DO $$ BEGIN EXECUTE 'DELETE FROM users'; END $$", severity: safety.Destructive, reason: deleteWithoutWhereReason},
		{name: "DROP TABLE of a built name", statement: "DO $$ BEGIN EXECUTE 'DROP TABLE ' || quote_ident(name); END $$", severity: safety.Destructive, reason: dropTableReason},
		{name: "SET NOT NULL", statement: "DO $$ BEGIN ALTER TABLE users ALTER COLUMN email SET NOT NULL; END $$", severity: safety.Warning, reason: "SET NOT NULL can fail when existing rows contain NULL"},

		{name: "SET NOT NULL of a built name", statement: "DO $$ BEGIN EXECUTE format('ALTER TABLE %I ALTER COLUMN email SET NOT NULL', name); END $$", severity: safety.Warning, reason: dynamicSQLReason},
		{name: "a drop in a comment and a message", statement: "DO $$ BEGIN -- DROP TABLE users;\nRAISE NOTICE 'DROP TABLE users'; END $$", severity: safety.Safe, reason: safe},
		{name: "another language", statement: "DO LANGUAGE plpython3u $$plpy.execute('DROP TABLE users')$$", severity: safety.Warning, reason: "the effect of the statement is unknown: it is written in plpython3u"},
	} {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)

			got, err := safety.AssessSQL(c.Context(), must.Must(builtin.New()), "postgres", []string{test.statement})

			c.Assert(err, qt.IsNil)
			c.Assert(got, qt.HasLen, 1)
			c.Assert(got[0].Severity, qt.Equals, test.severity)
			c.Assert(got[0].Reason, qt.Equals, test.reason)
		})
	}
}
