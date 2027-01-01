// Package migrateedit implements the migrations edit command: it edits a
// migration's up/down SQL (interactively via $EDITOR, or non-interactively from
// --up-file / --down-file) and rewrites the integrity file, refusing to edit an
// already-applied migration unless forced (#662).
package migrateedit

import (
	"context"
	"errors"
	"fmt"
	"os"

	"github.com/spf13/cobra"

	"ptah.run/internal/cli/internal/cmdutil"
	"ptah.run/internal/cli/internal/editor"
	"ptah.run/internal/cli/internal/migratemaint"
	"ptah.run/internal/fsdurable"
	"ptah.run/internal/migrateops"
)

type editInputs struct {
	upFile   string
	downFile string
	editor   string
}

// NewMigrateEditCommand returns the migrations edit command.
func NewMigrateEditCommand() *cobra.Command {
	opts := &migratemaint.Options{}
	inputs := &editInputs{}
	cmd := &cobra.Command{
		Use:   "edit",
		Short: "Edit a migration's SQL and rewrite the integrity file",
		Long: `migrations edit opens a migration's up/down pair for editing and then rewrites
ptah.sum / atlas.sum so the directory still validates. By default it opens the
files in $EDITOR (or $VISUAL, or --editor); for non-interactive use, pass
--up-file and/or --down-file to replace a direction with the contents of that
file. It refuses to edit a migration that is already applied in the database
given by --db-url unless --force is passed; without --db-url it warns that
applied state was not verified.`,
		Args:          cmdutil.NoPositionalArgs,
		SilenceUsage:  true,
		SilenceErrors: true,
		RunE: func(cmd *cobra.Command, _ []string) error {
			return runEdit(cmd, opts, inputs)
		},
	}
	migratemaint.RegisterFlags(cmd.Flags(), opts)
	cmd.Flags().StringVar(&inputs.upFile, "up-file", "", "Replace the up migration with the contents of this file (non-interactive)")
	cmd.Flags().StringVar(&inputs.downFile, "down-file", "", "Replace the down migration with the contents of this file (non-interactive)")
	cmd.Flags().StringVar(&inputs.editor, "editor", "", "Editor command to open the pair (defaults to $VISUAL, then $EDITOR)")
	cmd.SetFlagErrorFunc(cmdutil.FlagErrorFunc)
	return cmd
}

func runEdit(cmd *cobra.Command, opts *migratemaint.Options, inputs *editInputs) error {
	r, err := opts.Resolve(cmd)
	if err != nil {
		return cmdutil.Fail(cmd, err)
	}
	dir, version, format := r.Dir, r.Versions[0], r.Format
	if err := opts.Guard(cmd.Context(), cmd.OutOrStdout(), r.Versions, format, migratemaint.Edit); err != nil {
		return cmdutil.Fail(cmd, err)
	}
	upPath, downPath, err := migrateops.LocatePair(dir, version, format)
	if err != nil {
		return cmdutil.Fail(cmd, err)
	}

	if inputs.upFile != "" || inputs.downFile != "" {
		if err := replacePair(upPath, downPath, inputs); err != nil {
			return cmdutil.Fail(cmd, err)
		}
	} else if err := openEditor(cmd.Context(), inputs.editor, upPath, downPath); err != nil {
		return cmdutil.Fail(cmd, err)
	}

	res, err := migrateops.Rehash(dir, format)
	if err != nil {
		return cmdutil.Fail(cmd, err)
	}
	out := cmd.OutOrStdout()
	fmt.Fprintf(out, "Edited migration %s\n", version)
	fmt.Fprintf(out, "Wrote %s/%s\n", dir, res.SumFile)
	return nil
}

// replacePair prepares both directions before it changes either file. The
// sources may themselves be the two halves of the pair.
func replacePair(upPath, downPath string, inputs *editInputs) error {
	// Even a one-sided edit changes both bodies if one path links to the
	// other. For a pair edit the second rename would also lose its target.
	if upPath != "" && downPath != "" {
		up, err := os.Stat(upPath)
		if err != nil {
			return err
		}
		down, err := os.Stat(downPath)
		if err != nil {
			return err
		}
		if os.SameFile(up, down) {
			return errors.New("cannot edit the migration: the up and down paths name the same file")
		}
	}
	var edits []*fsdurable.Edit
	defer func() {
		for _, edit := range edits {
			edit.Discard()
		}
	}()
	for _, part := range []struct{ direction, target, src string }{
		{"up", upPath, inputs.upFile},
		{"down", downPath, inputs.downFile},
	} {
		if part.src == "" {
			continue
		}
		if part.target == "" {
			return fmt.Errorf("cannot replace the %s migration: it does not exist", part.direction)
		}
		data, err := os.ReadFile(part.src)
		if err != nil {
			return fmt.Errorf("read %s: %w", part.src, err)
		}
		info, err := os.Stat(part.target)
		if err != nil {
			return err
		}
		edit, err := fsdurable.StageEdit(part.target, info, data)
		if err != nil {
			return fmt.Errorf("prepare %s migration: %w", part.direction, err)
		}
		edits = append(edits, edit)
	}
	for i, edit := range edits {
		if err := edit.Commit(); err != nil {
			if i > 0 {
				return fmt.Errorf("the up migration changed but the pair could not be completed: %w", err)
			}
			return err
		}
	}
	return nil
}

// openEditor launches the resolved editor on the pair's existing files, wired to
// the current terminal for interactive editing.
func openEditor(ctx context.Context, editorCmd string, paths ...string) error {
	err := editor.Open(ctx, editorCmd, paths...)
	if errors.Is(err, editor.ErrNoEditor) {
		return fmt.Errorf("%w, or pass --editor, --up-file, or --down-file", err)
	}
	return err
}
