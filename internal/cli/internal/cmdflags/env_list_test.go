package cmdflags_test

import (
	"testing"

	qt "github.com/frankban/quicktest"
	"github.com/spf13/cobra"

	"ptah.run/internal/cli/internal/cmdflags"
)

// listCommand is a command with a list flag that has a default, a flag whose
// value can hold a comma, and one declared whole.
func listCommand(c *qt.C) *cobra.Command {
	cmd := &cobra.Command{Use: "seed"}
	cmd.Flags().StringArray("protected-env", []string{"prod"}, "")
	cmd.Flags().StringArray("root-dir", nil, "")
	cmd.Flags().StringArray("ignore", nil, "")
	c.Assert(cmdflags.ReadEnvWhole(cmd.Flags(), "ignore"), qt.IsNil)
	return cmd
}

func TestInitializeEnvReadsAListVariable_HappyPath(t *testing.T) {
	c := qt.New(t)
	t.Setenv("PTAH_PROTECTED_ENV", `live,"a,b"`)
	t.Setenv("PTAH_ROOT_DIR", "./a,b")
	t.Setenv("PTAH_IGNORE", "tables=audit_log,users")
	cmd := listCommand(c)

	err := cmdflags.InitializeEnv("PTAH", cmd)

	c.Assert(err, qt.IsNil)
	protected, err := cmd.Flags().GetStringArray("protected-env")
	c.Assert(err, qt.IsNil)
	c.Assert(protected, qt.DeepEquals, []string{"live", "a,b"})
	rootDirs, err := cmd.Flags().GetStringArray("root-dir")
	c.Assert(err, qt.IsNil)
	c.Assert(rootDirs, qt.DeepEquals, []string{"./a,b"})
	ignored, err := cmd.Flags().GetStringArray("ignore")
	c.Assert(err, qt.IsNil)
	c.Assert(ignored, qt.DeepEquals, []string{"tables=audit_log,users"})
	name, fromEnv := cmdflags.AppliedEnvName(cmd.Flags(), "protected-env")
	c.Assert(fromEnv, qt.IsTrue)
	c.Assert(name, qt.Equals, "PTAH_PROTECTED_ENV")
}

// A list that holds no value is read as unset, so the flag keeps its default.
func TestInitializeEnvReadsAListOfNothingAsUnset_HappyPath(t *testing.T) {
	c := qt.New(t)
	t.Setenv("PTAH_PROTECTED_ENV", " , ")
	cmd := listCommand(c)

	err := cmdflags.InitializeEnv("PTAH", cmd)

	c.Assert(err, qt.IsNil)
	protected, err := cmd.Flags().GetStringArray("protected-env")
	c.Assert(err, qt.IsNil)
	c.Assert(protected, qt.DeepEquals, []string{"prod"})
	_, value, empty := cmdflags.EmptyEnvName(cmd.Flags(), "protected-env")
	c.Assert(empty, qt.IsTrue)
	c.Assert(value, qt.Equals, " , ")
}

func TestInitializeEnvRefusesAMalformedList_FailurePath(t *testing.T) {
	c := qt.New(t)
	t.Setenv("PTAH_PROTECTED_ENV", "prod\nstaging")
	cmd := listCommand(c)

	err := cmdflags.InitializeEnv("PTAH", cmd)

	c.Assert(err, qt.ErrorMatches, `invalid list "prod\\nstaging" in PTAH_PROTECTED_ENV: it holds a line break.*`)
}
