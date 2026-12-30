package atlas

import (
	"io"
	"os"
	"strings"

	"github.com/spf13/cobra"

	"ptah.run/internal/atlasargs"
	"ptah.run/internal/atlascompatpolicy"
	"ptah.run/internal/atlasmigrateimport"
	"ptah.run/internal/cli/internal/cmdflags"
	"ptah.run/internal/cli/internal/cmdutil"
	"ptah.run/internal/cli/migratehash"
	"ptah.run/internal/migratesum"
	"ptah.run/migration/migrationfile"
)

// newAtlasMigrateHashCommand returns `atlas migrate hash`. A native Atlas
// directory forwards to `ptah migrations hash` unchanged; a directory in a
// foreign tool's layout, named with either spelling Atlas accepts, is hashed
// over that tool's file set here.
func newAtlasMigrateHashCommand(policy atlascompatpolicy.Policy) *cobra.Command {
	cmd := newAtlasMigrateIntegrityCommand(policy, atlasMigrateHashVerb(), runAtlasMigrateHash)
	cmd.Flags().Bool("force", false, "Deprecated")
	if err := cmdflags.DisableEnvBinding(cmd.Flags(), "force"); err != nil {
		panic(err)
	}
	if err := cmd.Flags().MarkDeprecated("force", "you can safely omit it."); err != nil {
		panic(err)
	}
	// This adapter forwards raw arguments. Consume the deprecated spelling
	// here so the native command never receives it. pflag still validates
	// the boolean and prints the same warning as on other commands.
	run := cmd.RunE
	cmd.RunE = func(cmd *cobra.Command, args []string) error {
		var forwarded []string
		flags := cmd.Flags()
		flags.SetOutput(cmd.ErrOrStderr())
		for i, arg := range args {
			if arg == "--" {
				forwarded = append(forwarded, args[i:]...)
				break
			}
			if arg == "--force" || strings.HasPrefix(arg, "--force=") {
				if err := flags.Parse([]string{arg}); err != nil {
					return failAtlasCommand(cmd, err)
				}
				continue
			}
			forwarded = append(forwarded, arg)
		}
		return run(cmd, forwarded)
	}
	return cmd
}

func newSilentNativeMigrateHashCommand() *cobra.Command {
	cmd := migratehash.NewMigrateHashCommand()
	run := cmd.RunE
	cmd.RunE = func(cmd *cobra.Command, args []string) error {
		// Atlas CE writes only the checksum file on success. The adapter creates
		// this native target for each execution, so suppressing its progress does
		// not retain a writer on the reusable compatibility command.
		cmd.SetOut(io.Discard)
		return run(cmd, args)
	}
	return cmd
}

func atlasMigrateHashVerb() atlasVerb {
	return atlasVerb{
		use:             "hash",
		short:           "Write or update the migration directory checksum",
		native:          "migrations hash",
		factory:         newSilentNativeMigrateHashCommand,
		nativeOnlyFlags: []string{"migrations-dir"},
		flags: []atlasargs.Flag{
			atlasMigrationsDirFlag(),
			atlasMigrateDirFormatFlag("dir-format"),
		},
	}
}

// runAtlasMigrateHash writes atlas.sum over the source files the selected
// foreign layout covers.
//
// The file set and its order come from atlasmigrateimport.SumFileNames, which
// reproduces Atlas CE's per-format selection, and the rolling hash from
// migratesum.ComputeAtlasFiles — the same pair `migrate validate` verifies
// with, so a directory this writes is one that verifies.
func runAtlasMigrateHash(
	cmd *cobra.Command,
	source atlasMigrateSource,
) error {
	if err := source.project.refuseWriteToReadOnlyMigrationDir(
		source.localDir, "atlas migrate hash",
	); err != nil {
		return cmdutil.Fail(cmd, err)
	}
	if source.project.isVirtualMigrationDir(source.localDir) {
		captured, err := source.project.captureLocal(source.localDir)
		if err != nil {
			return cmdutil.Fail(cmd, err)
		}
		names, err := atlasmigrateimport.SumFileNames(captured.FileSystem, source.format)
		if err != nil {
			return cmdutil.Fail(cmd, err)
		}
		if _, err := migratesum.ComputeAtlasFiles(captured.FileSystem, names); err != nil {
			return cmdutil.Fail(cmd, err)
		}
		return nil
	}
	if err := cmdutil.StatDir(source.dir); err != nil {
		return cmdutil.Fail(cmd, err)
	}
	fsys := os.DirFS(source.dir)
	names, err := atlasmigrateimport.SumFileNames(fsys, source.format)
	if err != nil {
		return cmdutil.Fail(cmd, err)
	}
	sum, err := migratesum.ComputeAtlasFiles(fsys, names)
	if err != nil {
		return cmdutil.Fail(cmd, err)
	}
	if err := migratesum.WritePrecomputedWithFormat(source.dir, migrationfile.DirFormatAtlas, sum); err != nil {
		return cmdutil.Fail(cmd, err)
	}

	return nil
}
