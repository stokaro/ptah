package migrationlintgate_test

import (
	"testing"
	"testing/fstest"

	qt "github.com/frankban/quicktest"

	"ptah.run/internal/builtintest"
	"ptah.run/internal/migrationlintgate"
	"ptah.run/migration/lint"
)

// sectionFS is a PostgreSQL directory whose one pending version creates a
// table named against a lower-case convention and a function with three
// paths, under policy.
func sectionFS(policy string) fstest.MapFS {
	return fstest.MapFS{
		lint.ConfigFileName: {Data: []byte(policy)},
		"0000000001_t.up.sql": {Data: []byte("CREATE TABLE \"BadName\" (id int);\n" +
			"CREATE FUNCTION f() RETURNS int LANGUAGE plpgsql AS $$\nBEGIN\n  IF a THEN RETURN 1; ELSIF b THEN RETURN 2; END IF;\n  RETURN 0;\nEND;\n$$;\n")},
		"0000000001_t.down.sql": {Data: []byte("DROP FUNCTION f();\nDROP TABLE \"BadName\";\n")},
	}
}

// A policy's naming and complexity sections reach the apply gate, so a gate
// that names their rules refuses on them as `migrations lint` reports them
// (stokaro/ptah#7215). The control gates on neither family: the same
// sections then refuse nothing, which shows the refusal comes from the gate
// section and not from the sections alone.
func TestAnalyze_PolicySectionsReachTheGate(t *testing.T) {
	const sections = "naming:\n  match: '^[a-z_]+$'\ncomplexity:\n  control-flow: 2\n" +
		"rules:\n  naming:\n    severity: error\n  complexity:\n    severity: error\n"
	for _, test := range []struct {
		name   string
		policy string
		want   []string
	}{
		{name: "gated on both families", policy: "dialect: postgres\n" + sections + "gate:\n  rules: [naming, complexity]\n",
			want: []string{"naming/table-name", "complexity/control-flow"}},
		{name: "control: gated on neither", policy: "dialect: postgres\n" + sections,
			want: make([]string, 0)},
	} {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)

			findings, err := migrationlintgate.Analyze(c.Context(), builtintest.Runtime(), sectionFS(test.policy),
				migrationlintgate.Pending{Versions: []int64{1}}, "postgres", "")

			c.Assert(err, qt.IsNil)
			c.Assert(gateRules(findings), qt.DeepEquals, test.want)
		})
	}
}
