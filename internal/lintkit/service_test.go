package lintkit_test

import (
	"context"
	"slices"
	"strings"
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/core/lintext"
	"ptah.run/internal/lintkit"
	"ptah.run/internal/lintscan"
)

// statements splits sql the way the bundled PostgreSQL owner does.
func statements(sql string) []lintext.Statement {
	return written("postgres", sql)
}

// written splits sql the way the owner of dialect does.
func written(dialect, sql string) []lintext.Statement {
	return lintscan.Split(sql, lintscan.ForDialect(dialect))
}

// wordRule reports a statement holding word, as a text rule of code.
func wordRule(code, word string, appliesToDown bool) lintkit.Rule {
	return lintkit.Rule{
		Rule: lintext.Rule{Name: code, Title: code, Severity: lintext.Warning, Targets: []string{"postgres"}, AppliesToDown: appliesToDown},
		Statement: func(_ *lintkit.File, statement *lintext.Statement) (bool, string) {
			return slices.Contains(statement.Words, word), "holds " + word
		},
	}
}

// renameRule wants the starting state for every RENAME, and reports the type
// the renamed column carried where the state has it.
func renameRule() lintkit.Rule {
	renames := func(file *lintkit.File) []int {
		var found []int
		for i, statement := range file.Statements {
			if slices.Contains(statement.Words, "RENAME") {
				found = append(found, i)
			}
		}
		return found
	}
	return lintkit.Rule{
		Rule:             lintext.Rule{Name: "design/xy301", Title: "t", Severity: lintext.Warning, Targets: []string{"postgres"}, Input: lintext.InputBaselineSchema},
		BaselineSubjects: renames,
		File: func(file *lintkit.File) []lintext.Violation {
			var violations []lintext.Violation
			for _, i := range renames(file) {
				column, ok := file.Baseline.Column("T", "A")
				if ok {
					violations = append(violations, lintext.Violation{Statement: i, Message: "a was " + column.DataType,
						Subjects: []lintext.Subject{{Kind: lintext.SubjectColumn, Name: "a", Parent: "t"}}})
				}
			}
			return violations
		},
	}
}

// renameRequest is a run over an up and a down file of version 2, an up file
// without a version, and an up file of version 3 with no rename, for codes.
func renameRequest(codes ...string) lintext.CheckRequest {
	return lintext.CheckRequest{Target: lintext.Target{Name: "postgres"}, Names: codes, Files: []lintext.File{
		{Name: "2.up.sql", Version: 2, Up: true, Statements: statements("DROP TABLE x;\nALTER TABLE t RENAME COLUMN a TO b;\n")},
		{Name: "2.down.sql", Version: 2, Down: true, Statements: statements("DROP TABLE y;\nALTER TABLE t RENAME COLUMN b TO a;\n")},
		{Name: "loose.up.sql", Up: true, Statements: statements("ALTER TABLE t RENAME COLUMN c TO d;\n")},
		{Name: "3.up.sql", Version: 3, Up: true, Statements: statements("SELECT 1;\n")},
	}}
}

// A statement rule judges up files, and down files where it applies to down;
// a file rule sees every file and reports what it finds there.
func TestRules_CheckMigrations_StatementAndFileRules(t *testing.T) {
	c := qt.New(t)
	fileRule := lintkit.Rule{Rule: lintext.Rule{Name: "design/xy103", Title: "t", Severity: lintext.Info, Targets: []string{"postgres"}},
		File: func(file *lintkit.File) []lintext.Violation {
			return []lintext.Violation{{Statement: -1, Message: file.Name}}
		}}
	rules := lintkit.Rules{wordRule("design/xy101", "DROP", false), wordRule("design/xy102", "DROP", true), fileRule}

	result, err := rules.CheckMigrations(c.Context(), renameRequest("design/xy101", "design/xy102", "design/xy103"))

	c.Assert(err, qt.IsNil)
	c.Assert(result, qt.DeepEquals, lintext.CheckResult{Complete: true, Findings: []lintext.Finding{
		{Name: "design/xy101", File: 0, Statement: 0, Message: "holds DROP"},
		{Name: "design/xy102", File: 0, Statement: 0, Message: "holds DROP"},
		{Name: "design/xy103", File: 0, Statement: -1, Message: "2.up.sql"},
		{Name: "design/xy102", File: 1, Statement: 0, Message: "holds DROP"},
		{Name: "design/xy103", File: 1, Statement: -1, Message: "2.down.sql"},
		{Name: "design/xy103", File: 2, Statement: -1, Message: "loose.up.sql"},
		{Name: "design/xy103", File: 3, Statement: -1, Message: "3.up.sql"},
	}})
	c.Assert(lintext.ValidateCheck(renameRequest("design/xy101", "design/xy102", "design/xy103"), result), qt.IsNil)
}

// directoryRule reports, on the first statement of each up file, the files
// before it that hold a DROP, which no single file can say.
func directoryRule() lintkit.Rule {
	return lintkit.Rule{
		Rule: lintext.Rule{Name: "design/xy104", Title: "t", Severity: lintext.Info, Targets: []string{"postgres"}},
		Directory: func(files []lintkit.File) [][]lintext.Violation {
			violations := make([][]lintext.Violation, len(files))
			var dropped []string
			for i, file := range files {
				if !file.IsUp {
					continue
				}
				violations[i] = []lintext.Violation{{Statement: 0, Message: "dropped before: " + strings.Join(dropped, ",")}}
				if slices.ContainsFunc(file.Statements, func(statement lintext.Statement) bool { return slices.Contains(statement.Words, "DROP") }) {
					dropped = append(dropped, file.Name)
				}
			}
			return violations[:len(violations)-1]
		},
	}
}

// A directory rule is called once with every file, in request order, and its
// answer for each file is reported as that file's; a file its answer stops
// short of gets nothing.
func TestRules_CheckMigrations_DirectoryRule(t *testing.T) {
	c := qt.New(t)

	result, err := lintkit.Rules{directoryRule()}.CheckMigrations(c.Context(), renameRequest("design/xy104"))

	c.Assert(err, qt.IsNil)
	c.Assert(result, qt.DeepEquals, lintext.CheckResult{Complete: true, Findings: []lintext.Finding{
		{Name: "design/xy104", File: 0, Statement: 0, Message: "dropped before: "},
		{Name: "design/xy104", File: 2, Statement: 0, Message: "dropped before: 2.up.sql"},
	}})
	c.Assert(lintext.ValidateCheck(renameRequest("design/xy104"), result), qt.IsNil)
}

// A baseline rule names its statements on an up file with a version where it
// wants any, on every call; the state a file rule reads is the one its file's version
// starts from, and it resolves nothing on the call that carries none.
func TestRules_CheckMigrations_BaselineRule(t *testing.T) {
	subjects := []lintext.BaselineSubject{{Name: "design/xy301", File: 0, Statements: []int{1}}}
	for _, test := range []struct {
		name     string
		baseline *lintext.Baseline
		want     []lintext.Finding
	}{
		{"no baseline", nil, nil},
		{"the version's state, which the down file of the version reads too", &lintext.Baseline{Columns: []lintext.BaselineColumn{
			{Version: 2, Table: "t", Name: "a", DataType: "integer"}}}, []lintext.Finding{
			{Name: "design/xy301", File: 0, Statement: 1, Message: "a was integer", Subjects: []lintext.Subject{{Kind: lintext.SubjectColumn, Name: "a", Parent: "t"}}},
			{Name: "design/xy301", File: 1, Statement: 1, Message: "a was integer", Subjects: []lintext.Subject{{Kind: lintext.SubjectColumn, Name: "a", Parent: "t"}}},
		}},
		{"another version's state", &lintext.Baseline{Columns: []lintext.BaselineColumn{{Version: 1, Table: "t", Name: "a", DataType: "integer"}}}, nil},
	} {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			request := renameRequest("design/xy301")
			request.Baseline = test.baseline

			result, err := lintkit.Rules{renameRule()}.CheckMigrations(c.Context(), request)

			c.Assert(err, qt.IsNil)
			c.Assert(result, qt.DeepEquals, lintext.CheckResult{Complete: true, Findings: test.want, BaselineSubjects: subjects})
			c.Assert(lintext.ValidateCheck(request, result), qt.IsNil)
		})
	}
}

func TestRules_CheckMigrations_FailurePath(t *testing.T) {
	canceled, cancel := context.WithCancel(context.Background())
	cancel()
	for _, test := range []struct {
		name    string
		ctx     context.Context
		codes   []string
		wantErr string
	}{
		{"a code no rule carries", context.Background(), []string{"design/xy999"}, `.*no rule named design/xy999`},
		{"cancellation", canceled, []string{"design/xy101"}, `context canceled`},
	} {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)

			result, err := lintkit.Rules{wordRule("design/xy101", "DROP", false)}.CheckMigrations(test.ctx, renameRequest(test.codes...))

			c.Assert(err, qt.ErrorMatches, test.wantErr)
			c.Assert(result, qt.DeepEquals, lintext.CheckResult{})
		})
	}
}

func TestRules_Validate_FailurePath(t *testing.T) {
	both := wordRule("design/xy101", "DROP", false)
	both.File = func(*lintkit.File) []lintext.Violation { return nil }
	neither := wordRule("design/xy101", "DROP", false)
	neither.Statement = nil
	withoutSubjects := renameRule()
	withoutSubjects.BaselineSubjects = nil
	textWithSubjects := wordRule("design/xy101", "DROP", false)
	textWithSubjects.BaselineSubjects = func(*lintkit.File) []int { return nil }
	invalid := wordRule("xy101", "DROP", false)
	fileAndDirectory := directoryRule()
	fileAndDirectory.File = func(*lintkit.File) []lintext.Violation { return nil }
	for _, test := range []struct {
		name    string
		rules   lintkit.Rules
		wantErr string
	}{
		{"both functions", lintkit.Rules{both}, `.*rule design/xy101 must set exactly one of Statement, File and Directory`},
		{"a file and a directory function", lintkit.Rules{fileAndDirectory}, `.*rule design/xy104 must set exactly one of Statement, File and Directory`},
		{"no function", lintkit.Rules{neither}, `.*rule design/xy101 must set exactly one of Statement, File and Directory`},
		{"a baseline rule naming no subjects", lintkit.Rules{withoutSubjects}, `.*rule design/xy301 sets BaselineSubjects exactly when its input reads a baseline`},
		{"a text rule naming subjects", lintkit.Rules{textWithSubjects}, `.*rule design/xy101 sets BaselineSubjects exactly when its input reads a baseline`},
		{"two rules of one code", lintkit.Rules{wordRule("design/xy101", "DROP", false), wordRule("design/xy101", "TRUNCATE", false)}, `.*two rules of name design/xy101`},
		{"a rule that does not validate", lintkit.Rules{invalid}, `.*rule name "xy101" must be a category.*`},
	} {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			c.Assert(test.rules.Validate(), qt.ErrorIs, lintext.ErrInvalid)
			c.Assert(test.rules.Validate(), qt.ErrorMatches, test.wantErr)
		})
	}
}

// Published is the rules as data, sharing no slice with them.
func TestRules_Published(t *testing.T) {
	c := qt.New(t)
	rules := lintkit.Rules{wordRule("design/xy101", "DROP", true), renameRule()}

	published := rules.Published()
	published[0].Targets[0] = "mysql"

	c.Assert(rules.Published(), qt.DeepEquals, []lintext.Rule{
		{Name: "design/xy101", Title: "design/xy101", Severity: lintext.Warning, Targets: []string{"postgres"}, AppliesToDown: true},
		{Name: "design/xy301", Title: "t", Severity: lintext.Warning, Targets: []string{"postgres"}, Input: lintext.InputBaselineSchema},
	})
}
