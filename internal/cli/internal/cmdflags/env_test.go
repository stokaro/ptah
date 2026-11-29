package cmdflags_test

import (
	"bytes"
	"testing"

	qt "github.com/frankban/quicktest"
	"github.com/spf13/cobra"
	"github.com/spf13/pflag"

	"ptah.run/internal/cli/internal/cmdflags"
	"ptah.run/internal/envbool/envbooltest"
)

func TestEnvNameNormalizesFlagName(t *testing.T) {
	c := qt.New(t)

	c.Assert(cmdflags.EnvName("PTAH", "db-url"), qt.Equals, "PTAH_DB_URL")
	c.Assert(cmdflags.EnvName("PTAH", "migration.lock-timeout"), qt.Equals, "PTAH_MIGRATION_LOCK_TIMEOUT")
}

func TestEnvBindingNameSkipsExplicitOnlyFlags(t *testing.T) {
	c := qt.New(t)
	flags := pflag.NewFlagSet("test", pflag.ContinueOnError)
	flags.String("url", "", "Database URL")
	flags.Bool("auto-approve", false, "Skip approval")
	c.Assert(cmdflags.DisableEnvBinding(flags, "auto-approve"), qt.IsNil)

	name, ok := cmdflags.EnvBindingName("PTAH", flags.Lookup("url"))
	c.Assert(ok, qt.IsTrue)
	c.Assert(name, qt.Equals, "PTAH_URL")
	name, ok = cmdflags.EnvBindingName("PTAH", flags.Lookup("auto-approve"))
	c.Assert(ok, qt.IsFalse)
	c.Assert(name, qt.Equals, "")
}

func TestForwardedEnvBindingsRemainVisibleForExplicitAdapterFlags(t *testing.T) {
	c := qt.New(t)
	cmd := &cobra.Command{Use: "adapter"}
	flags := cmd.Flags()
	flags.String("dir", "", "")
	c.Assert(cmdflags.AddForwardedEnvBinding(flags, "dir", "PTAH_MIGRATIONS_DIR"),
		qt.IsNil,
	)
	c.Assert(cmdflags.DisableEnvBinding(flags, "dir"), qt.IsNil)

	c.Assert(cmdflags.ForwardedEnvBindings(flags.Lookup("dir")),
		qt.DeepEquals,
		[]string{"PTAH_MIGRATIONS_DIR"},
	)
}

func TestInitializeEnvAppliesEnvironmentDefaults(t *testing.T) {
	c := qt.New(t)
	t.Setenv("PTAH_DB_URL", "postgres://example")
	t.Setenv("PTAH_VERBOSE", "true")

	var dbURL string
	var verbose bool
	root := &cobra.Command{Use: "ptah"}
	child := &cobra.Command{Use: "up"}
	child.Flags().StringVar(&dbURL, "db-url", "", "Database URL")
	child.Flags().BoolVar(&verbose, "verbose", false, "Verbose output")
	root.AddCommand(child)

	err := cmdflags.InitializeEnv("PTAH", child)

	c.Assert(err, qt.IsNil)
	c.Assert(dbURL, qt.Equals, "postgres://example")
	c.Assert(verbose, qt.IsTrue)
	c.Assert(child.Flags().Lookup("db-url").Changed, qt.IsTrue)
	c.Assert(child.Flags().Lookup("verbose").Changed, qt.IsTrue)
	c.Assert(child.Flags().Lookup("db-url").Usage, qt.Contains, "[env: PTAH_DB_URL]")
	c.Assert(child.Flags().Lookup("verbose").Usage, qt.Contains, "[env: PTAH_VERBOSE]")
}

func TestInitializeEnvDoesNotOverrideExplicitFlag(t *testing.T) {
	c := qt.New(t)
	t.Setenv("PTAH_DB_URL", "postgres://env")

	var dbURL string
	cmd := &cobra.Command{Use: "ptah"}
	cmd.Flags().StringVar(&dbURL, "db-url", "", "Database URL")
	c.Assert(cmd.Flags().Set("db-url", "postgres://cli"), qt.IsNil)

	err := cmdflags.InitializeEnv("PTAH", cmd)

	c.Assert(err, qt.IsNil)
	c.Assert(dbURL, qt.Equals, "postgres://cli")
}

func TestInitializeEnvIgnoresEmptyEnvironmentValues(t *testing.T) {
	c := qt.New(t)
	t.Setenv("PTAH_DB_URL", "")

	var dbURL string
	cmd := &cobra.Command{Use: "ptah"}
	cmd.Flags().StringVar(&dbURL, "db-url", "postgres://default", "Database URL")

	err := cmdflags.InitializeEnv("PTAH", cmd)

	c.Assert(err, qt.IsNil)
	c.Assert(dbURL, qt.Equals, "postgres://default")
}

// TestInitializeEnvSplitsEmptyByFlagType is where the boolean rule departs from
// the general one, and the two halves are asserted together so neither can be
// changed without meeting the other.
//
// An empty value keeps meaning "unset" for a string or a uint: those are types
// where "no value" is a thing an operator can plausibly want to spell. For a
// boolean it is a configuration error (stokaro/ptah#1334) -- `PTAH_DRY_RUN=` is
// a boolean with nothing in it, and reading it as `false` is how a broken shell
// expansion turned into a silent default.
func TestInitializeEnvSplitsEmptyByFlagType(t *testing.T) {
	tests := []struct {
		name        string
		envName     string
		register    func(*cobra.Command)
		wantMessage string
	}{
		{
			name:    "a string flag keeps ignoring an empty value",
			envName: "PTAH_DB_URL",
			register: func(cmd *cobra.Command) {
				cmd.Flags().String("db-url", "", "Database URL")
			},
		},
		{
			name:    "a uint flag keeps ignoring an empty value",
			envName: "PTAH_LATEST",
			register: func(cmd *cobra.Command) {
				cmd.Flags().Uint("latest", 0, "Latest versions")
			},
		},
		{
			name:    "a bool flag refuses an empty value",
			envName: "PTAH_DRY_RUN",
			register: func(cmd *cobra.Command) {
				cmd.Flags().Bool("dry-run", false, "Preview changes")
			},
			wantMessage: `invalid boolean value "" for PTAH_DRY_RUN`,
		},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			t.Setenv(test.envName, "")
			cmd := &cobra.Command{Use: "ptah"}
			test.register(cmd)

			err := cmdflags.InitializeEnv("PTAH", cmd)

			c.Assert(errMessage(err), qt.Equals, test.wantMessage)
		})
	}
}

// errMessage renders an error for comparison against a table row without a
// branch in the test body.
func errMessage(err error) string {
	if err == nil {
		return ""
	}
	return err.Error()
}

func TestInitializeEnvSkipsDisabledEnvironmentBinding(t *testing.T) {
	c := qt.New(t)
	t.Setenv("PTAH_AUTO_APPROVE", "true")

	var autoApprove bool
	cmd := &cobra.Command{Use: "ptah"}
	cmd.Flags().BoolVar(&autoApprove, "auto-approve", false, "Skip confirmation")
	c.Assert(cmdflags.DisableEnvBinding(cmd.Flags(), "auto-approve"), qt.IsNil)

	err := cmdflags.InitializeEnv("PTAH", cmd)

	c.Assert(err, qt.IsNil)
	c.Assert(autoApprove, qt.IsFalse)
	c.Assert(cmd.Flags().Lookup("auto-approve").Changed, qt.IsFalse)
	c.Assert(cmd.Flags().Lookup("auto-approve").Usage, qt.Not(qt.Contains), "[env: PTAH_AUTO_APPROVE]")
}

func TestInitializeEnvAnnotatesUsageOnce(t *testing.T) {
	c := qt.New(t)

	var dbURL string
	cmd := &cobra.Command{Use: "ptah"}
	cmd.Flags().StringVar(&dbURL, "db-url", "", "Database URL")

	err := cmdflags.InitializeEnv("PTAH", cmd)
	c.Assert(err, qt.IsNil)
	err = cmdflags.InitializeEnv("PTAH", cmd)

	c.Assert(err, qt.IsNil)
	c.Assert(cmd.Flags().Lookup("db-url").Usage, qt.Equals, "Database URL [env: PTAH_DB_URL]")
}

func TestInitializeEnvRejectsMalformedBoolean(t *testing.T) {
	c := qt.New(t)
	t.Setenv("PTAH_DRY_RUN", "notabool")

	var dryRun bool
	cmd := &cobra.Command{Use: "ptah"}
	cmd.Flags().BoolVar(&dryRun, "dry-run", false, "Preview changes")

	err := cmdflags.InitializeEnv("PTAH", cmd)

	c.Assert(err, qt.ErrorMatches, `invalid boolean value "notabool" for PTAH_DRY_RUN`)
	c.Assert(dryRun, qt.IsFalse)
	c.Assert(cmd.Flags().Lookup("dry-run").Changed, qt.IsFalse)
}

func TestInitializeEnvRejectsMalformedUnsignedIntegerWithoutMutation(t *testing.T) {
	c := qt.New(t)
	t.Setenv("PTAH_LIMIT", "many")

	var limit uint64
	cmd := &cobra.Command{Use: "ptah"}
	cmd.Flags().Uint64Var(&limit, "limit", 7, "Migration limit")

	err := cmdflags.InitializeEnv("PTAH", cmd)

	c.Assert(err, qt.ErrorMatches, `invalid unsigned integer value "many" for PTAH_LIMIT`)
	c.Assert(limit, qt.Equals, uint64(7))
	c.Assert(cmd.Flags().Lookup("limit").Changed, qt.IsFalse)
}

func TestInstallEnvBindingRejectsMalformedValueBeforeCommandHooks(t *testing.T) {
	c := qt.New(t)
	t.Setenv("PTAH_DRY_RUN", "notabool")

	var calls []string
	cmd := &cobra.Command{
		Use: "run",
		Args: func(_ *cobra.Command, _ []string) error {
			calls = append(calls, "args")
			return nil
		},
		PreRun: func(_ *cobra.Command, _ []string) {
			calls = append(calls, "pre-run")
		},
		Run: func(_ *cobra.Command, _ []string) {
			calls = append(calls, "run")
		},
	}
	cmd.Flags().Bool("dry-run", false, "Preview changes")
	cmdflags.InstallEnvBinding("PTAH", cmd)

	err := cmd.Execute()

	c.Assert(err, qt.ErrorMatches, `invalid boolean value "notabool" for PTAH_DRY_RUN`)
	c.Assert(calls, qt.HasLen, 0)
}

func TestInstallEnvBindingExplicitCLIWinsOverEnvironment(t *testing.T) {
	c := qt.New(t)
	t.Setenv("PTAH_DRY_RUN", "false")

	var dryRun bool
	var ran bool
	cmd := &cobra.Command{
		Use: "run",
		Run: func(_ *cobra.Command, _ []string) {
			ran = true
		},
	}
	cmd.Flags().BoolVar(&dryRun, "dry-run", false, "Preview changes")
	cmdflags.InstallEnvBinding("PTAH", cmd)
	cmd.SetArgs([]string{"--dry-run"})

	err := cmd.Execute()

	c.Assert(err, qt.IsNil)
	c.Assert(dryRun, qt.IsTrue)
	c.Assert(ran, qt.IsTrue)
}

// A typed flag wins over its variable, but the variable is still read: a value
// that does not parse is refused before the command runs, as it is on a run
// that leaves the flag out (stokaro/ptah#6664).
func TestInstallEnvBindingRefusesMalformedEnvironmentBesideATypedFlag(t *testing.T) {
	tests := []struct {
		name    string
		env     string
		value   string
		args    []string
		wantErr string
	}{
		{
			name:    "boolean",
			env:     "PTAH_DRY_RUN",
			value:   "notabool",
			args:    []string{"--dry-run=false"},
			wantErr: `invalid boolean value "notabool" for PTAH_DRY_RUN`,
		},
		{
			name:    "empty boolean",
			env:     "PTAH_DRY_RUN",
			args:    []string{"--dry-run"},
			wantErr: `invalid boolean value "" for PTAH_DRY_RUN`,
		},
		{
			name:    "unsigned integer",
			env:     "PTAH_LIMIT",
			value:   "many",
			args:    []string{"--limit", "2"},
			wantErr: `invalid unsigned integer value "many" for PTAH_LIMIT`,
		},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			t.Setenv(test.env, test.value)
			var ran bool
			cmd := &cobra.Command{
				Use: "run",
				Run: func(_ *cobra.Command, _ []string) {
					ran = true
				},
			}
			cmd.Flags().Bool("dry-run", false, "Preview changes")
			cmd.Flags().Uint("limit", 0, "Apply at most this many")
			cmdflags.InstallEnvBinding("PTAH", cmd)
			cmd.SetArgs(test.args)

			err := cmd.Execute()

			c.Assert(err, qt.ErrorMatches, test.wantErr)
			c.Assert(ran, qt.IsFalse)
		})
	}
}

func TestInstallEnvBindingAppliesInheritedPersistentFlag(t *testing.T) {
	c := qt.New(t)
	t.Setenv("PTAH_VERBOSE", "true")

	var verbose bool
	var ran bool
	root := &cobra.Command{Use: "ptah"}
	root.PersistentFlags().BoolVar(&verbose, "verbose", false, "Verbose output")
	child := &cobra.Command{
		Use: "run",
		Run: func(_ *cobra.Command, _ []string) {
			ran = true
		},
	}
	root.AddCommand(child)
	cmdflags.InstallEnvBinding("PTAH", root)
	root.SetArgs([]string{"run"})

	err := root.Execute()

	c.Assert(err, qt.IsNil)
	c.Assert(verbose, qt.IsTrue)
	c.Assert(ran, qt.IsTrue)
}

func TestInstallEnvBindingIgnoresMalformedValueForUnselectedCommand(t *testing.T) {
	c := qt.New(t)
	t.Setenv("PTAH_DRY_RUN", "notabool")

	root := &cobra.Command{Use: "ptah"}
	preview := &cobra.Command{Use: "preview", Run: func(_ *cobra.Command, _ []string) {}}
	preview.Flags().Bool("dry-run", false, "Preview changes")
	var ran bool
	run := &cobra.Command{
		Use: "run",
		Run: func(_ *cobra.Command, _ []string) {
			ran = true
		},
	}
	root.AddCommand(preview, run)
	cmdflags.InstallEnvBinding("PTAH", root)
	root.SetArgs([]string{"run"})

	err := root.Execute()

	c.Assert(err, qt.IsNil)
	c.Assert(ran, qt.IsTrue)
}

func TestInstallEnvBindingHelpDoesNotParseEnvironment(t *testing.T) {
	c := qt.New(t)
	t.Setenv("PTAH_DRY_RUN", "notabool")

	cmd := &cobra.Command{Use: "run", Run: func(_ *cobra.Command, _ []string) {}}
	cmd.Flags().Bool("dry-run", false, "Preview changes")
	cmdflags.InstallEnvBinding("PTAH", cmd)
	var out bytes.Buffer
	cmd.SetOut(&out)
	cmd.SetErr(&out)
	cmd.SetArgs([]string{"--help"})

	err := cmd.Execute()

	c.Assert(err, qt.IsNil)
	c.Assert(out.String(), qt.Contains, "[env: PTAH_DRY_RUN]")
}

// TestSetOnCommandLineSeparatesArgvFromEnvironment pins the distinction pflag's
// Changed bit cannot make. InitializeEnv applies a PTAH_* value through
// FlagSet.Set, which marks the flag Changed exactly as an argv occurrence does,
// so a rule about what the operator wrote has to ask a different question.
func TestSetOnCommandLineSeparatesArgvFromEnvironment(t *testing.T) {
	c := qt.New(t)
	t.Setenv("PTAH_DRY_RUN", "1")

	cmd := &cobra.Command{Use: "apply"}
	cmd.Flags().Bool("dry-run", false, "Preview changes")
	cmd.Flags().Bool("auto-approve", false, "Skip approval")
	c.Assert(cmd.Flags().Set("auto-approve", "true"), qt.IsNil)

	c.Assert(cmdflags.InitializeEnv("PTAH", cmd), qt.IsNil)

	c.Assert(cmd.Flags().Lookup("dry-run").Changed, qt.IsTrue)
	c.Assert(cmdflags.SetOnCommandLine(cmd.Flags(), "dry-run"), qt.IsFalse)
	c.Assert(cmdflags.SetOnCommandLine(cmd.Flags(), "auto-approve"), qt.IsTrue)
	c.Assert(cmdflags.SetOnCommandLine(cmd.Flags(), "absent"), qt.IsFalse)
}

// TestSetOnCommandLineForgetsAPreviousExecution covers a command tree reused for
// a second run, which is how the compatibility CLI is driven under test. The
// marker recorded when the environment supplied a value must not outlive the
// execution that recorded it, or the next run reads a typed flag as an
// environment default.
func TestSetOnCommandLineForgetsAPreviousExecution(t *testing.T) {
	c := qt.New(t)
	t.Setenv("PTAH_DRY_RUN", "1")

	cmd := &cobra.Command{Use: "apply"}
	cmd.Flags().Bool("dry-run", false, "Preview changes")
	c.Assert(cmdflags.InitializeEnv("PTAH", cmd), qt.IsNil)
	c.Assert(cmdflags.SetOnCommandLine(cmd.Flags(), "dry-run"), qt.IsFalse)

	envbooltest.Unset("PTAH_DRY_RUN")(t)
	c.Assert(cmdflags.InitializeEnv("PTAH", cmd), qt.IsNil)

	c.Assert(cmdflags.SetOnCommandLine(cmd.Flags(), "dry-run"), qt.IsTrue)
}

// TestMutuallyExclusiveOnCommandLineMatchesCobrasSentence keeps the replacement
// for MarkFlagsMutuallyExclusive byte-identical to what cobra emits, including
// the declaration-order group list and the sorted list of flags that were set.
func TestMutuallyExclusiveOnCommandLineMatchesCobrasSentence(t *testing.T) {
	c := qt.New(t)

	cmd := &cobra.Command{Use: "apply"}
	cmd.Flags().Bool("dry-run", false, "Preview changes")
	cmd.Flags().Bool("auto-approve", false, "Skip approval")
	c.Assert(cmd.Flags().Set("dry-run", "true"), qt.IsNil)
	c.Assert(cmd.Flags().Set("auto-approve", "true"), qt.IsNil)

	err := cmdflags.MutuallyExclusiveOnCommandLine(cmd.Flags(), "dry-run", "auto-approve")

	c.Assert(err, qt.IsNotNil)
	c.Assert(err.Error(), qt.Equals,
		"if any flags in the group [dry-run auto-approve] are set none of the others can be;"+
			" [auto-approve dry-run] were all set")
}

// TestMutuallyExclusiveOnCommandLineIgnoresEnvironmentMembers is the control
// that makes the test above about the command line rather than about Changed.
func TestMutuallyExclusiveOnCommandLineIgnoresEnvironmentMembers(t *testing.T) {
	c := qt.New(t)
	t.Setenv("PTAH_DRY_RUN", "1")

	cmd := &cobra.Command{Use: "apply"}
	cmd.Flags().Bool("dry-run", false, "Preview changes")
	cmd.Flags().Bool("auto-approve", false, "Skip approval")
	c.Assert(cmd.Flags().Set("auto-approve", "true"), qt.IsNil)
	c.Assert(cmdflags.InitializeEnv("PTAH", cmd), qt.IsNil)

	c.Assert(cmdflags.MutuallyExclusiveOnCommandLine(cmd.Flags(), "dry-run", "auto-approve"), qt.IsNil)
}

// TestWithdrawEnvValueRestoresTheDeclaredDefault covers the half of the
// precedence rule that MutuallyExclusiveOnCommandLine leaves out: after a
// withdrawal the flag has to read as one nobody set, through both the value a
// command consumes and the two questions a precedence rule asks.
func TestWithdrawEnvValueRestoresTheDeclaredDefault(t *testing.T) {
	c := qt.New(t)
	t.Setenv("PTAH_SPEC", "/from/the/environment.yaml")

	cmd := &cobra.Command{Use: "describe"}
	cmd.Flags().String("spec", "", "Path to the specification")
	c.Assert(cmdflags.InitializeEnv("PTAH", cmd), qt.IsNil)
	c.Assert(cmd.Flags().Lookup("spec").Value.String(), qt.Equals, "/from/the/environment.yaml")

	c.Assert(cmdflags.WithdrawEnvValue(cmd.Flags(), "spec"), qt.IsNil)

	c.Assert(cmd.Flags().Lookup("spec").Value.String(), qt.Equals, "")
	c.Assert(cmd.Flags().Lookup("spec").Changed, qt.IsFalse)
	c.Assert(cmdflags.SetOnCommandLine(cmd.Flags(), "spec"), qt.IsFalse)
}

// TestWithdrawEnvValueLeavesATypedFlagAlone is the control. A helper that
// cleared the flag whatever its value came from would satisfy the test above
// and quietly discard what the operator wrote.
func TestWithdrawEnvValueLeavesATypedFlagAlone(t *testing.T) {
	c := qt.New(t)

	cmd := &cobra.Command{Use: "describe"}
	cmd.Flags().String("spec", "", "Path to the specification")
	c.Assert(cmd.Flags().Set("spec", "/typed.yaml"), qt.IsNil)
	c.Assert(cmdflags.InitializeEnv("PTAH", cmd), qt.IsNil)

	c.Assert(cmdflags.WithdrawEnvValue(cmd.Flags(), "spec"), qt.IsNil)

	c.Assert(cmd.Flags().Lookup("spec").Value.String(), qt.Equals, "/typed.yaml")
	c.Assert(cmdflags.SetOnCommandLine(cmd.Flags(), "spec"), qt.IsTrue)
	c.Assert(cmdflags.WithdrawEnvValue(cmd.Flags(), "absent"), qt.IsNil)
}

// TestWithdrawEnvValueRefusesASliceFlag pins the limitation stated at the
// declaration. Set appends for a slice, so restoring the default by re-parsing
// it would leave the default appended to the environment value it was meant to
// remove; the refusal is what keeps that from happening silently.
func TestWithdrawEnvValueRefusesASliceFlag(t *testing.T) {
	c := qt.New(t)
	t.Setenv("PTAH_VAR", "one")

	cmd := &cobra.Command{Use: "apply"}
	cmd.Flags().StringSlice("var", nil, "Variables")
	c.Assert(cmdflags.InitializeEnv("PTAH", cmd), qt.IsNil)

	err := cmdflags.WithdrawEnvValue(cmd.Flags(), "var")

	c.Assert(err, qt.ErrorMatches, `cannot withdraw the environment value of slice flag --var`)
}

// TestExclusiveOnCommandLineLetsTheTypedFlagDecide is stokaro/ptah#2648
// finding 11 measured at the package boundary: PTAH_SPEC exported and --release
// typed must leave the run naming the release alone, rather than refusing it or
// answering it from the file the variable happened to name.
func TestExclusiveOnCommandLineLetsTheTypedFlagDecide(t *testing.T) {
	c := qt.New(t)
	t.Setenv("PTAH_SPEC", "/from/the/environment.yaml")

	cmd := &cobra.Command{Use: "describe"}
	cmd.Flags().String("spec", "", "Path to the specification")
	cmd.Flags().String("release", "", "OCI reference of a published release")
	c.Assert(cmd.Flags().Set("release", "oci://registry/app:v1"), qt.IsNil)
	c.Assert(cmdflags.InitializeEnv("PTAH", cmd), qt.IsNil)

	c.Assert(cmdflags.ExclusiveOnCommandLine(cmd.Flags(), "spec", "release"), qt.IsNil)

	c.Assert(cmd.Flags().Lookup("spec").Value.String(), qt.Equals, "")
	c.Assert(cmd.Flags().Lookup("release").Value.String(), qt.Equals, "oci://registry/app:v1")
}

// TestExclusiveOnCommandLineStillRefusesATypedPair proves the withdrawal did
// not buy the run above by giving up the refusal. The sentence is cobra's, and
// it is asserted whole so a group that stopped refusing cannot pass by
// returning some other error.
func TestExclusiveOnCommandLineStillRefusesATypedPair(t *testing.T) {
	c := qt.New(t)

	cmd := &cobra.Command{Use: "describe"}
	cmd.Flags().String("spec", "", "Path to the specification")
	cmd.Flags().String("release", "", "OCI reference of a published release")
	c.Assert(cmd.Flags().Set("spec", "/typed.yaml"), qt.IsNil)
	c.Assert(cmd.Flags().Set("release", "oci://registry/app:v1"), qt.IsNil)

	err := cmdflags.ExclusiveOnCommandLine(cmd.Flags(), "spec", "release")

	c.Assert(err, qt.ErrorMatches,
		`if any flags in the group \[spec release\] are set none of the others can be; `+
			`\[release spec\] were all set`)
}

// TestExclusiveOnCommandLineWithdrawsNothingWhenNothingWasTyped is the control
// for the environment's own run: with no member typed, PTAH_SPEC still decides,
// which is the whole point of binding it.
func TestExclusiveOnCommandLineWithdrawsNothingWhenNothingWasTyped(t *testing.T) {
	c := qt.New(t)
	t.Setenv("PTAH_SPEC", "/from/the/environment.yaml")

	cmd := &cobra.Command{Use: "describe"}
	cmd.Flags().String("spec", "", "Path to the specification")
	cmd.Flags().String("release", "", "OCI reference of a published release")
	c.Assert(cmdflags.InitializeEnv("PTAH", cmd), qt.IsNil)

	c.Assert(cmdflags.ExclusiveOnCommandLine(cmd.Flags(), "spec", "release"), qt.IsNil)

	c.Assert(cmd.Flags().Lookup("spec").Value.String(), qt.Equals, "/from/the/environment.yaml")
}

// newBoundedRunFlags is the shape ExclusiveValues is for: a pair of flags whose
// declared defaults each spell "no bound".
func newBoundedRunFlags() *cobra.Command {
	cmd := &cobra.Command{Use: "up"}
	cmd.Flags().Uint64("limit", 0, "Apply only the first N pending migrations")
	cmd.Flags().String("to-version", "", "Apply pending migrations up to this version")
	return cmd
}

// TestExclusiveValuesIgnoresAMemberLeftAtItsDefault is the pipeline that writes
// both flags on every run and leaves one of its variables empty. The empty
// value is the documented spelling for "no bound", so the run asks for one
// bound and the other member is not part of a conflict.
func TestExclusiveValuesIgnoresAMemberLeftAtItsDefault(t *testing.T) {
	tests := []struct {
		name          string
		limit         string
		toVersion     string
		wantLimit     string
		wantToVersion string
	}{
		{
			name:          "an empty version beside a batch limit",
			limit:         "2",
			toVersion:     "",
			wantLimit:     "2",
			wantToVersion: "",
		},
		{
			name:          "a zero limit beside a version",
			limit:         "0",
			toVersion:     "2",
			wantLimit:     "0",
			wantToVersion: "2",
		},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			cmd := newBoundedRunFlags()
			c.Assert(cmd.Flags().Set("limit", test.limit), qt.IsNil)
			c.Assert(cmd.Flags().Set("to-version", test.toVersion), qt.IsNil)

			c.Assert(cmdflags.ExclusiveValues(cmd.Flags(), "limit", "to-version"), qt.IsNil)

			c.Assert(cmd.Flags().Lookup("limit").Value.String(), qt.Equals, test.wantLimit)
			c.Assert(cmd.Flags().Lookup("to-version").Value.String(), qt.Equals, test.wantToVersion)
		})
	}
}

// TestExclusiveValuesRefusesATypedPair proves the reading above did not buy
// those runs by giving up the refusal, and keeps the sentence cobra's where
// cobra would have written it.
func TestExclusiveValuesRefusesATypedPair(t *testing.T) {
	c := qt.New(t)
	cmd := newBoundedRunFlags()
	c.Assert(cmd.Flags().Set("limit", "1"), qt.IsNil)
	c.Assert(cmd.Flags().Set("to-version", "2"), qt.IsNil)

	err := cmdflags.ExclusiveValues(cmd.Flags(), "limit", "to-version")

	c.Assert(err, qt.IsNotNil)
	c.Assert(err.Error(), qt.Equals,
		"if any flags in the group [limit to-version] are set none of the others can be;"+
			" [limit to-version] were all set")
}

// TestExclusiveValuesRefusesAPairTheEnvironmentCarries names the variables
// rather than the flags. Nothing on the command line says which value the
// operator meant, and a refusal naming --limit sends them to grep a script that
// never mentions it.
func TestExclusiveValuesRefusesAPairTheEnvironmentCarries(t *testing.T) {
	c := qt.New(t)
	t.Setenv("PTAH_LIMIT", "1")
	t.Setenv("PTAH_TO_VERSION", "2")
	cmd := newBoundedRunFlags()
	c.Assert(cmdflags.InitializeEnv("PTAH", cmd), qt.IsNil)

	err := cmdflags.ExclusiveValues(cmd.Flags(), "limit", "to-version")

	c.Assert(err, qt.IsNotNil)
	c.Assert(err.Error(), qt.Equals,
		"if any flags in the group [limit to-version] are set none of the others can be;"+
			" [PTAH_LIMIT PTAH_TO_VERSION] were all set")
}

// TestExclusiveValuesLetsTheTypedFlagWithdrawTheEnvironmentValue is the control
// for the refusal above: one variable exported and the other member typed is a
// run the operator can have, and the flag they wrote decides it.
func TestExclusiveValuesLetsTheTypedFlagWithdrawTheEnvironmentValue(t *testing.T) {
	c := qt.New(t)
	t.Setenv("PTAH_LIMIT", "1")
	cmd := newBoundedRunFlags()
	c.Assert(cmd.Flags().Set("to-version", "2"), qt.IsNil)
	c.Assert(cmdflags.InitializeEnv("PTAH", cmd), qt.IsNil)

	c.Assert(cmdflags.ExclusiveValues(cmd.Flags(), "limit", "to-version"), qt.IsNil)

	c.Assert(cmd.Flags().Lookup("limit").Value.String(), qt.Equals, "0")
	c.Assert(cmd.Flags().Lookup("to-version").Value.String(), qt.Equals, "2")
}

// TestExclusiveValuesLeavesASingleEnvironmentValueAlone is the second control:
// the refusal closes on a pair, and one variable on its own still decides the
// run, which is what binding it is for.
func TestExclusiveValuesLeavesASingleEnvironmentValueAlone(t *testing.T) {
	c := qt.New(t)
	t.Setenv("PTAH_TO_VERSION", "2")
	cmd := newBoundedRunFlags()
	c.Assert(cmdflags.InitializeEnv("PTAH", cmd), qt.IsNil)

	c.Assert(cmdflags.ExclusiveValues(cmd.Flags(), "limit", "to-version"), qt.IsNil)

	c.Assert(cmd.Flags().Lookup("to-version").Value.String(), qt.Equals, "2")
}
