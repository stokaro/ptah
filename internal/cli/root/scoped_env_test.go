package root_test

import (
	"strings"
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/internal/cli/internal/cmdflags"
	"ptah.run/internal/cli/internal/sourcepull"
	"ptah.run/internal/cli/root"
	"ptah.run/internal/envbinding"
)

func TestUnrelatedEnvironmentDefaults(t *testing.T) {
	for _, test := range []struct {
		path, flag, other, value, want string
	}{
		{"migrations ls", "latest", "PTAH_LATEST", "1", "PTAH_LS_LATEST"},
		{"migrations log", "limit", "PTAH_LIMIT", "1", "PTAH_LOG_LIMIT"},
		{"migrations push", "version", "PTAH_VERSION", "3", "PTAH_PUSH_VERSION"},
		{"schema push", "version", "PTAH_VERSION", "3", "PTAH_PUSH_VERSION"},
		{"migrations pull", "tag", "PTAH_TAG", "v1", "PTAH_GIT_TAG"},
		{"schema pull", "tag", "PTAH_TAG", "v1", "PTAH_GIT_TAG"},
		{"migrations pull", "format", "PTAH_FORMAT", "json", "PTAH_ARCHIVE_FORMAT"},
		{"schema pull", "format", "PTAH_FORMAT", "json", "PTAH_ARCHIVE_FORMAT"},
		{"viz", "format", "PTAH_FORMAT", "json", "PTAH_VISUALIZATION_FORMAT"},
		{"schema annotations", "format", "PTAH_FORMAT", "json", "PTAH_ANNOTATION_FORMAT"},
		{"migrations down", "plan", "PTAH_PLAN", "./plan.json", "PTAH_ROLLBACK_PLAN"},
		{"schema export", "to", "PTAH_TO", "file://one.sql", "PTAH_EXPORT_TARGET"},
		{"schema export", "from", "PTAH_FROM", "file://one.sql", "PTAH_EXPORT_SOURCE"},
		{"inference rollback", "to", "PTAH_TO", "file://one.sql", "PTAH_ROLLBACK_GENERATION"},
		{"migrations import", "from", "PTAH_FROM", "file://one.sql", "PTAH_IMPORT_SOURCE"},
	} {
		t.Run(test.path+" "+test.flag, func(t *testing.T) {
			c := qt.New(t)
			t.Setenv(test.other, test.value)
			cmd, _, err := root.NewRootCommand().Find(strings.Fields(test.path))
			c.Assert(err, qt.IsNil)
			flag := cmd.Flags().Lookup(test.flag)
			c.Assert(flag, qt.IsNotNil)
			c.Assert(cmdflags.InitializeEnv("PTAH", cmd), qt.IsNil)
			c.Assert(flag.Changed, qt.IsFalse)
			name, bound := envbinding.Of("PTAH", flag)
			c.Assert(name, qt.Equals, test.want)
			c.Assert(bound, qt.IsTrue)
			c.Assert(flag.Usage, qt.Contains, "[env: "+test.want+"]")
			t.Setenv(test.want, "1")
			c.Assert(cmdflags.InitializeEnv("PTAH", cmd), qt.IsNil)
			c.Assert(flag.Changed, qt.IsTrue)
		})
	}
}

func TestPushLatestRequiresTypedFlag(t *testing.T) {
	for _, path := range []string{"migrations push", "schema push"} {
		t.Run(path, func(t *testing.T) {
			c := qt.New(t)
			t.Setenv("PTAH_LATEST", "1")
			t.Setenv("PTAH_LS_LATEST", "1")
			cmd, _, err := root.NewRootCommand().Find(strings.Fields(path))
			c.Assert(err, qt.IsNil)
			c.Assert(cmdflags.InitializeEnv("PTAH", cmd), qt.IsNil)
			flag := cmd.Flags().Lookup("latest")
			c.Assert(flag, qt.IsNotNil)
			c.Assert(flag.Changed, qt.IsFalse)
			c.Assert(flag.Value.String(), qt.Equals, "false")
			c.Assert(flag.Usage, qt.Not(qt.Contains), "[env:")
			c.Assert(cmd.Flags().Set("latest", "true"), qt.IsNil)
			c.Assert(flag.Value.String(), qt.Equals, "true")
		})
	}
}

func TestPullRefusalNamesEnvironmentVariable(t *testing.T) {
	for _, path := range []string{"migrations pull", "schema pull"} {
		for _, variable := range []string{"PTAH_GIT_TAG", "PTAH_ARCHIVE_FORMAT"} {
			t.Run(path+" "+variable, func(t *testing.T) {
				c := qt.New(t)
				t.Setenv(variable, "source")
				cmd, _, err := root.NewRootCommand().Find(strings.Fields(path))
				c.Assert(err, qt.IsNil)
				c.Assert(cmdflags.InitializeEnv("PTAH", cmd), qt.IsNil)
				err = sourcepull.RefuseFlags(cmd.Flags(), sourcepull.OCI)
				c.Assert(err, qt.IsNotNil)
				c.Assert(err.Error(), qt.Contains, variable)
			})
		}
	}
}
