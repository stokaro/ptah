package migrationlintreport

import (
	"context"
	"fmt"

	"ptah.run/dbschema"
	"ptah.run/internal/lintscan"
	"ptah.run/internal/observedchange"
	"ptah.run/internal/readscope"
	"ptah.run/internal/schemaselection"
	"ptah.run/internal/sqlserverbatch"
	"ptah.run/migration/lint"
	"ptah.run/migration/migrator"
)

// changeObserver reads the dev database before and after each statement of the
// analyzed files whose words do not show what it runs, for a run with
// [Options.ObserveChanges]. A nil observer observes nothing.
type changeObserver struct {
	devURL string
	// wanted are the versions the analysis reads.
	wanted map[int64]bool
	// dialect names the dialect the rules read the files as, which the
	// connection may have settled.
	dialect func() string

	// version is the migration that runs, and next the place its next hidden
	// statement has.
	version int64
	next    int
	// open is the hidden statement that ran last and whose state after it is
	// not read yet, and before the state it started from.
	open   *lint.ObservedChange
	before observedchange.State
	// current is the state read last, and nil once a statement ran after it.
	current *observedchange.State

	changes []lint.ObservedChange
}

// newChangeObserver returns the observer of a run, or nil for one that judges a
// block by its text.
func newChangeObserver(opts Options, dialect string) *changeObserver {
	if !opts.ObserveChanges || sqlserverbatch.Reads(dialect) {
		return nil
	}
	return &changeObserver{devURL: opts.DevURL}
}

// observed is what the rules read as [lint.Options.Observed]: nil for a run that
// judges a block by its text, and never nil for another, which changed nothing
// that was not observed.
func (o *changeObserver) observed() []lint.ObservedChange {
	if o == nil {
		return nil
	}
	return append(make([]lint.ObservedChange, 0, len(o.changes)), o.changes...)
}

// reads names the files to observe, those analysis selected, and the dialect
// the rules read them as.
func (o *changeObserver) reads(analysis lint.Analysis, dialect func() string) {
	if o == nil {
		return
	}
	o.dialect, o.wanted = dialect, make(map[int64]bool)
	for _, file := range analysis.SelectedFiles() {
		if file.IsUp {
			o.wanted[file.Version] = true
		}
	}
}

func (o *changeObserver) versionObserver() func(context.Context, *migrator.Migration, *dbschema.DatabaseConnection) error {
	if o == nil {
		return nil
	}
	return func(ctx context.Context, migration *migrator.Migration, conn *dbschema.DatabaseConnection) error {
		if err := o.close(ctx, conn); err != nil || migration == nil {
			return err
		}
		o.version, o.next = migration.Version, 0
		return nil
	}
}

func (o *changeObserver) replayedObserver(ctx context.Context) func(*dbschema.DatabaseConnection) error {
	if o == nil {
		return nil
	}
	return func(conn *dbschema.DatabaseConnection) error { return o.close(ctx, conn) }
}

func (o *changeObserver) statementObserver() func(context.Context, *dbschema.DatabaseConnection, string) error {
	if o == nil {
		return nil
	}
	return o.beforeStatement
}

// beforeStatement reads the state a hidden statement starts from. Behind another
// hidden statement it is the one that statement left.
func (o *changeObserver) beforeStatement(ctx context.Context, conn *dbschema.DatabaseConnection, sql string) error {
	if err := o.close(ctx, conn); err != nil {
		return err
	}
	current := o.current
	o.current = nil
	if !o.wanted[o.version] {
		return nil
	}
	mode := lintscan.ForDialect(o.dialect())
	read := lintscan.Split(sql, mode)
	if len(read) != 1 || !mode.HidesWhatItRuns(read[0]) {
		return nil
	}
	if current == nil {
		state, err := o.read(ctx, conn)
		if err != nil {
			return err
		}
		current = &state
	}
	o.open, o.before = &lint.ObservedChange{Version: o.version, Index: o.next}, *current
	o.next++
	return nil
}

// close reads the state the open statement left, and records what it changed.
func (o *changeObserver) close(ctx context.Context, conn *dbschema.DatabaseConnection) error {
	if o.open == nil {
		return nil
	}
	after, err := o.read(ctx, conn)
	if err != nil {
		return err
	}
	o.open.SQL = observedchange.SQL(o.dialect(), o.before, after)
	if len(o.open.SQL) > 0 {
		o.changes = append(o.changes, *o.open)
	}
	o.open, o.current = nil, &after
	return nil
}

// read is the state of every schema the dev URL gives the run.
func (o *changeObserver) read(ctx context.Context, conn *dbschema.DatabaseConnection) (observedchange.State, error) {
	info := conn.Info()
	schemas := []string{info.Schema}
	if schemaselection.Realm(info.Dialect, o.devURL, info.Schema) {
		realm, err := schemaselection.RealmSchemas(ctx, info.Dialect, info.Capabilities, conn)
		if err != nil {
			return observedchange.State{}, fmt.Errorf("list the dev database schemas around a statement: %w", err)
		}
		schemas = realm
	}
	held, err := dbschema.ReadSchemaWithSchemasContext(readscope.Report(ctx), conn, schemas)
	if err != nil {
		return observedchange.State{}, fmt.Errorf("read the dev database schema around a statement: %w", err)
	}
	return observedchange.State{Schemas: schemas, Default: info.Schema, Database: held}, nil
}
