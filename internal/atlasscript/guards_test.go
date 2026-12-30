package atlasscript_test

import (
	"strings"
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/internal/atlasscript"
)

func TestParse_UnknownSettings_FailurePath(t *testing.T) {
	for _, tt := range []struct{ field, document string }{
		{"expect_row", "script \"exec\" \"s\" {\nexec {\nsql=\"DELETE FROM t\"\nexpect_row=3\n}\n}"},
		{"rows", "script \"query\" \"s\" {\nquery {\nsql=\"SELECT email FROM users\"\nrows { email = string }\n}\n}"},
		{"use", "script \"query\" \"s\" {\nuse=[mask.nope]\nquery { sql=\"SELECT 1\" }\n}"},
		{"format", "script \"query\" \"s\" {\nquery {\nsql=\"SELECT 1\"\nformat=BOGUS\n}\n}"},
		{"keep_left", "mask \"m\" {\nmethod=\"PARTIAL\"\nkeep_left=-1\n}\nscript \"query\" \"s\" {\nquery { sql=\"SELECT 1\" }\n}"},
		{"expect_rows", "script \"query\" \"s\" {\nquery {\nsql=\"SELECT 1\"\nexpect_rows=1\n}\n}"},
		{"limit", strings.Replace(purgeScript, "init {", "init {\nlimit=5", 1)},
		{"other", strings.Replace(purgeScript, "do {", "do {\nother=true", 1)},
		{"extra", strings.Replace(purgeScript, "cursor { id = int }", "cursor {\nid=int\nextra {}\n}", 1)},
		{"exec", strings.Replace(purgeScript, "do {", "exec { sql=\"DELETE FROM items\" }\ndo {", 1)},
		{"condition", strings.Replace(purgeScript, "\n}\n", "\n condition { sql=\"SELECT 1\" }\n}\n", 1)},
	} {
		t.Run(tt.field, func(t *testing.T) {
			c := qt.New(t)
			scripts, err := atlasscript.Parse([]byte(tt.document), "s.hcl")
			c.Assert(err, qt.ErrorMatches, `s\.hcl:\d+: .*`+tt.field+`.*`)
			c.Assert(scripts, qt.IsNil)
		})
	}
}

func TestRunLoop_GuardOnce_HappyPath(t *testing.T) {
	c := qt.New(t)
	db := manyRows(c, 4)
	script := parse(c, strings.Replace(purgeScript, "iterator", `condition "enough" { sql = "SELECT count(*) > 2 FROM items" }
 iterator`, 1))[0]
	outcome, err := atlasscript.RunLoop(c.Context(), db, script, atlasscript.RunOptions{})
	c.Assert(err, qt.IsNil)
	c.Assert(outcome.Batches, qt.Equals, 2)
	var count int
	c.Assert(db.QueryRowContext(c.Context(), "SELECT count(*) FROM items").Scan(&count), qt.IsNil)
	c.Assert(count, qt.Equals, 0)
}

func TestRunLoop_FalseGuardPrecedesIterator(t *testing.T) {
	c := qt.New(t)
	script := parse(c, strings.Replace(purgeScript, "iterator", `condition "stop" { sql = "SELECT 0" }
 iterator`, 1))[0]
	outcome, err := atlasscript.RunLoop(c.Context(), seeded(c), script, atlasscript.RunOptions{})
	c.Assert(err, qt.ErrorIs, atlasscript.ErrConditionFalse)
	c.Assert(outcome.Batches, qt.Equals, 0)
}

func TestRunExec_NumericAndTextConditions_HappyPath(t *testing.T) {
	for _, value := range []string{"'YES'", "'on'", "'5.00'", "'-0.0001'", "1, 'why'"} {
		t.Run(value, func(t *testing.T) {
			c := qt.New(t)
			db := seeded(c)
			script := parse(c, `script "exec" "purge" {
 condition "enough" { sql = "SELECT `+value+`" }
 exec { sql = "DELETE FROM users" }
}`)[0]
			_, err := atlasscript.RunExec(c.Context(), db, script, atlasscript.RunOptions{})
			c.Assert(err, qt.IsNil)
			c.Assert(countUsers(c, db), qt.Equals, 0)
		})
	}
}

func TestRunExec_UnreadableCondition_FailurePath(t *testing.T) {
	for _, value := range []string{"NULL", "'maybe'", "'NaN'"} {
		t.Run(value, func(t *testing.T) {
			c := qt.New(t)
			db := seeded(c)
			script := parse(c, `script "exec" "purge" {
 condition "enough" { sql = "SELECT `+value+`" }
 exec { sql = "DELETE FROM users" }
}`)[0]
			_, err := atlasscript.RunExec(c.Context(), db, script, atlasscript.RunOptions{})
			c.Assert(err, qt.ErrorMatches, `condition "enough".*cannot read.*(NULL|string).*`)
			c.Assert(countUsers(c, db), qt.Equals, 2)
		})
	}
}

const maskDocument = `script "query" "report" {
 query {
  sql="SELECT id,email,note AS note_enc FROM users ORDER BY id"
  mask {
   method="REDACT"
   columns=["*_ENC","E*"]
  }
 }
}`

func TestRunQuery_GlobMask_HappyPath(t *testing.T) {
	c := qt.New(t)
	var out strings.Builder
	_, err := atlasscript.RunQuery(c.Context(), seeded(c), parse(c, maskDocument)[0], atlasscript.RunOptions{Out: &out})
	c.Assert(err, qt.IsNil)
	c.Assert(out.String(), qt.Equals, "id,email,note_enc\n1,***,***\n2,***,***\n")
}

func TestRunQuery_UnmatchedMask_FailurePath(t *testing.T) {
	c := qt.New(t)
	var out strings.Builder
	script := parse(c, strings.Replace(maskDocument, "E*", "emial", 1))[0]
	_, err := atlasscript.RunQuery(c.Context(), seeded(c), script, atlasscript.RunOptions{Out: &out})
	c.Assert(err, qt.ErrorMatches, `.*emial.*`)
	c.Assert(out.String(), qt.Equals, "")
}

func TestParse_BrokenGlob_FailurePath(t *testing.T) {
	c := qt.New(t)
	_, err := atlasscript.Parse([]byte(strings.Replace(maskDocument, "E*", "[", 1)), "s.hcl")
	c.Assert(err, qt.ErrorMatches, `s\.hcl:6: .*pattern.*`)
}
