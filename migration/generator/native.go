package generator

// A migration of a native migration format: the engine's provider writes the
// up and down files from the units the plan renders, in a format of its own
// such as a JSON document of commands, and the host writes the bytes it gets.

import (
	"context"
	"fmt"
	"io"
	"slices"
	"strconv"
	"strings"

	"ptah.run/catalog"
	"ptah.run/core/ast"
	"ptah.run/core/difftypes"
	"ptah.run/core/platform"
	"ptah.run/core/renderer"
	"ptah.run/core/schemamodel"
	"ptah.run/dbschema"
	"ptah.run/internal/migrationsplit"
	"ptah.run/internal/omissionnote"
	"ptah.run/internal/roundingscan"
	"ptah.run/internal/rundiag"
	"ptah.run/migration/diffpolicy"
	"ptah.run/migration/migrator"
)

// nativeFormat is the native migration format the plan's files are written
// in, or "" for SQL; see [GenerateMigrationOptions.MigrationFormat].
func (opts GenerateMigrationOptions) nativeFormat(conn *dbschema.DatabaseConnection) (string, error) {
	formats := migrator.MigrationFormatsOf(conn)
	switch {
	case opts.MigrationFormat != "" && slices.Contains(formats, opts.MigrationFormat):
		return opts.MigrationFormat, nil
	case opts.MigrationFormat != "" && len(formats) == 0:
		return "", fmt.Errorf("the %s engine declares no migration format, so its migrations are written in SQL; "+
			"migration format %q is not one", conn.Info().Dialect, opts.MigrationFormat)
	case opts.MigrationFormat != "":
		return "", fmt.Errorf("the %s engine declares no migration format %q; it declares %s",
			conn.Info().Dialect, opts.MigrationFormat, quotedFormats(formats))
	case len(formats) > 1:
		return "", fmt.Errorf("the %s engine declares migration formats %s; name the one to write with --migration-format",
			conn.Info().Dialect, quotedFormats(formats))
	case len(formats) == 1:
		return formats[0], nil
	}
	return "", nil
}

func quotedFormats(formats []string) string {
	quoted := make([]string, len(formats))
	for i, format := range formats {
		quoted[i] = strconv.Quote(format)
	}
	return strings.Join(quoted, ", ")
}

// refuseNativeOptions refuses an option a file of a native format cannot
// honor: each one writes into the file, or reads the SQL a file holds.
func (opts GenerateMigrationOptions) refuseNativeOptions(format string) error {
	for _, option := range []struct {
		set  bool
		what string
	}{
		{opts.CheckDestructive, "a destructive-statement check (--check-destructive), which reads SQL statements"},
		{opts.ReportFormat != "", "a safety report (--report), which assesses SQL statements"},
		{opts.ShadowDatabaseURL != "", "shadow verification (--shadow-db), which replays SQL migrations"},
		{opts.SchemaQualifier != "", "a schema qualifier (--qualifier), which rewrites the names in SQL statements"},
	} {
		if option.set {
			return fmt.Errorf("a migration of format %q cannot carry %s", format, option.what)
		}
	}
	return nil
}

// planNativeMigrationFiles plans the up and down files of a migration of a
// native format: it renders each direction's planned nodes in
// [renderer.FormFile], so that each unit holds on any database at the
// migration's version, and asks the engine's provider to write those units.
// A change the provider cannot render that way, and a unit it cannot write,
// stop the plan with the reason, and no file is written.
func planNativeMigrationFiles(
	ctx context.Context,
	conn *dbschema.DatabaseConnection,
	diff *difftypes.SchemaDiff,
	desired *schemamodel.Database,
	current *catalog.Database,
	version int64,
	opts GenerateMigrationOptions,
	format string,
) ([]generatedMigrationSpec, error) {
	if err := opts.refuseNativeOptions(format); err != nil {
		return nil, err
	}
	info := conn.Info()
	if changes := roundingscan.Changes(diff, info.Dialect); len(changes) > 0 {
		return nil, fmt.Errorf("a migration of format %q cannot carry the check that reads the rows of column %s before its type changes",
			format, changes[0].Table+"."+changes[0].Column)
	}
	encoder, ok := conn.SchemaWriter().(migrationsplit.Encoder)
	if !ok {
		return nil, fmt.Errorf("the %s connection writes no migration of format %q", info.Dialect, format)
	}
	if skipSet := diffpolicy.NewSkipSet(opts.DiffPolicy.SkipChangeKinds...); !skipSet.Empty() {
		var skipped []diffpolicy.SkippedChange
		diff, skipped = diffpolicy.ApplyForDialect(diff, skipSet, info.Dialect)
		for _, change := range skipped {
			note(opts.Diagnostics, change.Comment())
		}
	}
	plan, err := PlanBidirectionalSchemaDiff(ctx, BidirectionalSchemaPlanOptions{
		Runtime:       opts.Runtime,
		Diff:          diff,
		DesiredSchema: desired,
		CurrentSchema: current,
		Dialect:       info.Dialect,
		Capabilities:  info.Capabilities,
		Policy:        bidirectionalPlanPolicy(opts.DiffPolicy),
	})
	if err != nil {
		return nil, err
	}
	writer := nativeWriter{encoder: encoder, runtime: opts.Runtime, plan: plan, format: format, name: opts.MigrationName, notes: opts.Diagnostics}
	up, upUnits, err := writer.write(ctx, migrationsplit.Up, plan.Forward.Nodes)
	if err != nil || upUnits == 0 {
		return nil, err
	}
	down, _, err := writer.write(ctx, migrationsplit.Down, plan.Reverse.Nodes)
	if err != nil {
		return nil, err
	}
	return []generatedMigrationSpec{{Version: version, Name: opts.MigrationName, Native: nativeBodies{format: format, up: up, down: down}}}, nil
}

// nativeWriter writes the files of one native migration.
type nativeWriter struct {
	encoder migrationsplit.Encoder
	runtime Runtime
	plan    *BidirectionalSchemaPlan
	format  string
	name    string
	notes   io.Writer
}

// write returns the body of the file of direction that runs nodes, and the
// number of units it holds. An omission the rendering reports goes to the
// run's diagnostics, and an owner's note to notes, since the provider writes
// nothing into the file but the units.
func (w nativeWriter) write(ctx context.Context, direction migrationsplit.Direction, nodes []ast.Node) (string, int, error) {
	target := platform.NormalizeDialect(w.plan.Dialect)
	if target == "" {
		target = w.plan.Dialect
	}
	output, err := renderer.Render(ctx, w.runtime, renderer.Request{
		Target: target, Capabilities: w.plan.Capabilities, Nodes: nodes, Form: renderer.FormFile,
	})
	if err != nil {
		return "", 0, fmt.Errorf("error rendering the %s migration: %w", direction, err)
	}
	omissionnote.Report(ctx, rundiag.Stream(ctx), output.Omissions)
	units := make([]renderer.Fragment, 0, len(output.Fragments))
	for _, fragment := range output.Fragments {
		switch {
		case fragment.Annotation != nil:
			note(w.notes, fmt.Sprintf("%s migration: %s", direction, *fragment.Annotation))
		case fragment.Native != nil || strings.TrimSpace(fragment.SQL) != "":
			units = append(units, fragment)
		}
	}
	if direction == migrationsplit.Up && len(units) == 0 {
		return "", 0, nil
	}
	body, err := w.encoder.EncodeMigration(ctx, w.format, direction, w.name, units)
	if err != nil {
		return "", 0, err
	}
	return body, len(units), nil
}

// note writes one line of a note the file cannot carry to out, when there
// is one.
func note(out io.Writer, line string) {
	if out == nil {
		return
	}
	_, _ = fmt.Fprintln(out, "note: "+strings.TrimSpace(line))
}
