// Package stmttrace carries a statement tracer from a caller of the migrator
// to the loop that executes a migration file's statements.
//
// The migrator's public [migrator.StatementObserver] hears about a statement
// after it succeeded, which is what a checkpoint needs and not what a
// measurement needs: a profile has to know when a statement started, and it has
// to hear about the statement that failed or was canceled, because that one
// held its locks too. A tracer is told both ends of every statement it runs.
//
// The tracer travels in the context rather than as a migrator option because
// it is a measurement of one run, not a property of the migrations: the
// profiling workflow in migration/dbtest installs it around one test step, and
// the migrator reads it where the statements run. It observes and cannot
// change anything: its methods return nothing, so a tracer can neither abort a
// migration nor alter a statement.
//
// [migrator.StatementObserver]: ptah.run/migration/migrator.StatementObserver
package stmttrace

import "context"

// Statement identifies one statement of a migration file.
type Statement struct {
	// File is the migration file the statement belongs to, as the migrator
	// names it in its own errors.
	File string
	// Index is the 1-based position of the statement in the file, and Total
	// the number of statements the file splits into.
	Index, Total int
	// Text is the statement's SQL as it is sent, or the source text of a
	// unit of a native migration format, which the provider runs.
	Text string
}

// Tracer is told when a statement starts and how it ends.
//
// Started and Finished are called from the goroutine running the migration,
// in that order, once each per executed statement. A statement the migrator
// skips because an earlier attempt already committed it is not reported.
type Tracer interface {
	Started(stmt Statement)
	// Finished receives the statement's error, nil on success. A canceled
	// context arrives here as the error the execution returned.
	Finished(stmt Statement, err error)
}

type contextKey struct{}

// With returns ctx carrying tracer. A nil tracer returns ctx unchanged.
func With(ctx context.Context, tracer Tracer) context.Context {
	if tracer == nil {
		return ctx
	}
	return context.WithValue(ctx, contextKey{}, tracer)
}

// Run executes fn as stmt, telling the tracer in ctx, if any, before and after.
// It returns fn's error unchanged.
func Run(ctx context.Context, stmt Statement, fn func() error) error {
	tracer, _ := ctx.Value(contextKey{}).(Tracer)
	if tracer == nil {
		return fn()
	}
	tracer.Started(stmt)
	err := fn()
	tracer.Finished(stmt, err)
	return err
}
