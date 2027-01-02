package root_test

import (
	"encoding/json"
	"io/fs"
	"os"
	"regexp"
	"strings"
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/internal/envbinding"
)

// outputFormatVariables are the variables whose names promise an output format.
var outputFormatVariables = []string{
	"PTAH_FORMAT", "PTAH_JSON", "PTAH_REPORT", "PTAH_VISUALIZATION_FORMAT", "PTAH_ANNOTATION_FORMAT",
}

// No environment variable chooses the form of a native command's output. An
// exported one reaches every command of a job, and a value meant for a linter
// would change what an inspect prints.
func TestNativeOutputFormatsReadNoVariable(t *testing.T) {
	c := qt.New(t)

	for _, one := range nativeFlags(regexp.MustCompile(`^format$`)) {
		c.Check(envbinding.Disabled(one.flag), qt.IsTrue, qt.Commentf("%s", one.command))
		c.Check(one.flag.Usage, qt.Not(qt.Contains), "[env:", qt.Commentf("%s", one.command))
	}
	for _, one := range nativeFlags(regexp.MustCompile(``)) {
		variable, _ := envbinding.Of("PTAH", one.flag)
		c.Check(outputFormatVariables, qt.Not(qt.Contains), variable, qt.Commentf("%s --%s", one.command, one.flag.Name))
	}
}

// A variable that looks as if it chose the format leaves the output as it is,
// whatever its value, and the run says so once on standard error.
func TestNativeRunsReportAnIgnoredFormatVariable(t *testing.T) {
	status := []string{"migrations", "status", "--db-url", "sqlite://t.db", "--migrations-dir", "migrations"}
	for _, test := range []struct {
		name     string
		args     []string
		variable string
		value    string
	}{
		{"a versioned command with PTAH_JSON", status, "PTAH_JSON", "1"},
		{"a value that does not parse", status, "PTAH_JSON", "maybe"},
		{"an empty value", status, "PTAH_JSON", ""},
		{"a schema command with PTAH_JSON", []string{"schema", "plan", "--db-url", "sqlite://t.db", "--schema-file", "s.sql", "--dry-run"}, "PTAH_JSON", "1"},
		{"a schema command with PTAH_FORMAT", []string{"schema", "inspect", "--db-url", "sqlite://t.db"}, "PTAH_FORMAT", "json"},
		{"a plan with PTAH_REPORT", []string{"migrations", "plan", "--db-url", "sqlite://t.db", "--schema-file", "s.sql"}, "PTAH_REPORT", "json"},
		{"a format another command has", []string{"viz", "--schema-file", "s.sql"}, "PTAH_FORMAT", "sarif"},
		{"a diagram", []string{"viz", "--schema-file", "s.sql"}, "PTAH_VISUALIZATION_FORMAT", "dot"},
		{"the annotation schema", []string{"schema", "annotations"}, "PTAH_ANNOTATION_FORMAT", "json"},
	} {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			inFixtureProject(c)
			want, wantErr, code := runRoot(c, test.args...)
			c.Assert(code, qt.Equals, 0, qt.Commentf("%s", wantErr))
			c.Assert(os.RemoveAll("t.db"), qt.IsNil)
			c.Setenv(test.variable, test.value)

			stdout, stderr, code := runRoot(c, test.args...)

			c.Assert(code, qt.Equals, 0)
			c.Assert(stdout, qt.Equals, want)
			c.Assert(stderr, qt.Equals, "note: ignored "+test.variable+
				": no environment variable chooses an output format; use --format.\n"+wantErr)
		})
	}
}

// The same holds for the variables named after another spelling of a flag.
func TestNativeRunsReportAVariableThatSetsNoFlag(t *testing.T) {
	const output = "the variable of --output is PTAH_OUTPUT"
	migrationTest := []string{"migrations", "test", "--dir", "tests", "--migrations-dir", "migrations", "--db-url", "sqlite://:memory:"}
	for _, test := range []struct {
		name     string
		args     []string
		variable string
		instead  string
	}{
		{"a file", []string{"schema", "annotations"}, "PTAH_OUT", output},
		{"a directory", []string{"schema", "inspect", "--db-url", "sqlite://t.db"}, "PTAH_OUT_DIR", output},
		{"the seeds of a test", migrationTest, "PTAH_SEED_DIR", "the variable of --seeds-dir is PTAH_SEEDS_DIR"},
	} {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			inFixtureProject(c)
			_, wantErr, want := runRoot(c, test.args...)
			c.Assert(os.RemoveAll("t.db"), qt.IsNil)
			c.Setenv(test.variable, "elsewhere")

			_, stderr, code := runRoot(c, test.args...)

			c.Assert(code, qt.Equals, want)
			c.Assert(stderr, qt.Equals, "note: ignored "+test.variable+": "+test.instead+".\n"+wantErr)
			_, err := os.Stat("elsewhere")
			c.Assert(err, qt.ErrorIs, fs.ErrNotExist)
		})
	}
}

// One note names every such variable, and a document stays the only text on
// standard output.
func TestNativeRunsReportSeveralFormatVariablesOnce(t *testing.T) {
	c := qt.New(t)
	inFixtureProject(c)
	c.Setenv("PTAH_FORMAT", "sarif")
	c.Setenv("PTAH_JSON", "0")

	stdout, stderr, code := runRoot(c, "migrations", "status", "--db-url", "sqlite://t.db",
		"--migrations-dir", "migrations", "--format", "json")

	c.Assert(code, qt.Equals, 0, qt.Commentf("%s", stderr))
	c.Assert(json.Valid([]byte(stdout)), qt.IsTrue, qt.Commentf("%s", stdout))
	c.Assert(strings.Count(stderr, "note: ignored"), qt.Equals, 1)
	c.Assert(stderr, qt.Contains, "ignored PTAH_FORMAT, PTAH_JSON:")
}

// A command without --format has nothing such a variable could have changed.
func TestNativeRunWithoutAFormatIsSilentAboutTheVariables(t *testing.T) {
	c := qt.New(t)
	inFixtureProject(c)
	c.Setenv("PTAH_FORMAT", "json")

	_, stderr, code := runRoot(c, "schema", "render", "--schema-file", "s.sql", "--dialect", "sqlite")

	c.Assert(code, qt.Equals, 0, qt.Commentf("%s", stderr))
	c.Assert(stderr, qt.Not(qt.Contains), "PTAH_FORMAT")
}

// The archive words belong to --archive-format, and a pull that gets one in
// --format names that flag.
func TestPullFormat_FailurePath(t *testing.T) {
	for _, command := range []string{"migrations", "schema"} {
		for _, test := range []struct{ value, want string }{
			{"tar.gz", `invalid --format value "tar\.gz": expected text or json; the type of an archive goes to --archive-format`},
			{"ZIP", `invalid --format value "ZIP": expected text or json; the type of an archive goes to --archive-format`},
			{"yaml", `invalid --format value "yaml": expected text or json`},
		} {
			t.Run(command+"/"+test.value, func(t *testing.T) {
				c := qt.New(t)
				_, stderr, code := runRoot(c, command, "pull", "https://h.example/a", "--format", test.value)
				c.Assert(code, qt.Equals, 2)
				c.Assert(stderr, qt.Matches, "error: "+test.want+"\n")
			})
		}
	}
}
