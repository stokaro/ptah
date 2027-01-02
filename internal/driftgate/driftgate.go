// Package driftgate is the drift check of a migration target: a comparison of
// the target with the schema its applied history produces, made under the
// migration lock. A migration run makes it before any pending migration runs,
// and a report-only run makes it and applies nothing.
//
// The comparison baseline is the history the revision table records, not the
// directory's latest state, so a pending migration's changes are never read as
// drift. The check runs where the selection does, after the history read the
// selection was made from, so a cooperating runner cannot move the history
// between the check and the apply. DDL issued by something that does not take
// the migration lock can still land after the check; the lock coordinates
// runners, not every session that can alter the schema.
//
// `ptah migrations up --check-drift`, the atlas.hcl `check "migrate_apply" {
// drift {} }` block of both binaries and `ptah migrations drift` run this one
// check. They differ only in the [Options] their surface selects, and in
// whether the migrator runs the check as a [Check.Guard] or the caller runs it
// with [Check.Run].
package driftgate

import (
	"context"
	"errors"
	"fmt"
	"io"
	"strings"
	"time"

	"ptah.run/catalog"
	"ptah.run/config"
	"ptah.run/core/difftypes"
	"ptah.run/core/planext"
	"ptah.run/core/schemamodel"
	"ptah.run/dbschema"
	"ptah.run/engine"
	"ptah.run/internal/atlasfilter"
	"ptah.run/internal/atlasschema"
	"ptah.run/internal/backslashmode"
	"ptah.run/internal/enumrebuild"
	"ptah.run/internal/planstyle"
	"ptah.run/internal/revisiontable"
	"ptah.run/internal/schemaselection"
	"ptah.run/internal/storedschema"
	"ptah.run/migration/migrator"
	"ptah.run/migration/planner"
	"ptah.run/migration/shadow"
)

// OnDrift says what a check that did not come back clean does to the run.
type OnDrift int

const (
	// Refuse stops the run before any pending migration: a drifted target is
	// a [*DriftError] and a check that could not decide is an
	// [*UnavailableError].
	Refuse OnDrift = iota
	// Continue records what the check found and lets the run go on. The caller
	// reports it, with [WriteReport] or [WriteUnavailable].
	Continue
)

// HistoryReader reads the applied history the check replays.
// [*migrator.Migrator] is one.
type HistoryReader interface {
	AppliedHistory(ctx context.Context) (migrator.AppliedHistory, error)
}

// Options configures a [Check].
type Options struct {
	// Stored is the stored schema of the applied history, from [FindStored]. It
	// takes the place of the replay, and ShadowURL is not read.
	Stored *storedschema.Stored
	// ShadowURL is the disposable database the applied history is replayed
	// on. It must be empty and distinct from the target.
	ShadowURL string
	// Selection is what the comparison leaves out, with where each selector
	// came from and the stream that is told about one that matched nothing.
	Selection      atlasschema.LiveSelection
	ConnectTimeout time.Duration
	Runtime        *engine.Runtime
	// Conn is the target.
	Conn *dbschema.DatabaseConnection
	// History reads the history the target's revision table records.
	History HistoryReader
	// MetadataTables are the target's bookkeeping tables under the names the
	// run configured, which no migration creates.
	MetadataTables revisiontable.Tables
	// IgnoredExtensions names extensions the target may hold that no applied
	// migration creates, as `ignore_extensions` in ptah.yaml does.
	IgnoredExtensions []string
	// DiffPolicy is the policy the plans of the project env follow, from
	// [atlasschema.ProjectDiffPolicy]. Where such a plan drops an object the
	// env's schema.mode block leaves undecided, the target holds an object the
	// applied history does not create, and the check cannot decide: the env does
	// not say whether it manages the object.
	DiffPolicy atlasschema.DiffPolicy
	OnDrift    OnDrift
	// SkipWithoutHistory skips the check on a target with no applied
	// migration, where there is no history to compare with. Without it the
	// check compares the target with an empty schema.
	SkipWithoutHistory bool
	// Trust is the caller's trust in the SQL the replay runs on the shadow
	// database; see [shadow.ReplayTrust].
	Trust shadow.ReplayTrust
	// MigrationsEngine is the storage engine of the revision table the replay
	// writes on the shadow database; see
	// [shadow.AppliedVerifyOptions.MigrationsEngine].
	MigrationsEngine string
}

// Check is one run's drift check. A nil *Check is a check nobody asked for: it
// guards nothing and found nothing.
type Check struct {
	opts Options
	// compare tunes the comparison of the database with its history.
	compare *config.CompareOptions
	result  *migrator.DriftCheck
	skipped bool
}

// New returns the check opts describe. It reads the variable that asks for the
// declared order of an enum's values, so a malformed value is refused before
// the check runs, also one set to continue; see
// [atlasschema.DiffPolicy.RequestReorder].
func New(opts Options) (*Check, error) {
	compare := atlasschema.DiffPolicy{IgnoredExtensions: opts.IgnoredExtensions}.CompareOptions()
	if err := opts.DiffPolicy.RequestReorder(compare); err != nil {
		return nil, err
	}
	return &Check{opts: opts, compare: compare}, nil
}

// OnDrift is what a check that did not come back clean does to the run, or
// [Refuse] for a nil check.
func (c *Check) OnDrift() OnDrift {
	if c == nil {
		return Refuse
	}
	return c.opts.OnDrift
}

// Guard is the check as the migrator runs it: under the lock, for every
// selection including an empty one. A nil check guards nothing.
func (c *Check) Guard() migrator.MigrationPlanGuard {
	if c == nil {
		return nil
	}
	return func(ctx context.Context, _ migrator.MigrationPlan) error {
		_, err := c.Run(ctx)
		if c.opts.OnDrift == Continue {
			return nil
		}
		return err
	}
}

// Result is what one run of a check found.
type Result struct {
	// Check is the outcome, in the form a run document reports it.
	Check migrator.DriftCheck
	// Diff is the change that brings the target back to the schema its
	// applied history produces, which Check.Findings itemize. It is nil unless
	// Check.Outcome is [migrator.DriftDrifted].
	Diff *difftypes.SchemaDiff
	// Undecided are the objects the applied history creates that the check could
	// not decide on, when it found drift as well: the drift decides the
	// outcome, and Diff does not cover these. A check that found
	// no drift reports them in Check.Findings, as one that could not decide.
	Undecided []migrator.DriftFinding
}

// Run makes the check now and returns what it found, for a caller that runs
// it itself rather than through the migrator. The caller holds the target's
// migration lock, as [migrator.Migrator.HoldMigrationLock] does, so the history
// it reads is the history the target still has when the target is read.
//
// A drifted target comes back with a [*DriftError], and a check that could not
// decide with an [*UnavailableError]; the result says what was found either
// way. [Options.OnDrift] does not apply here: the caller decides what the
// outcome does. A check skipped under [Options.SkipWithoutHistory] returns the
// zero Result and no error, and [Check.Skipped] then reports true. What Run
// found is also what [Check.Found] returns afterwards.
func (c *Check) Run(ctx context.Context) (Result, error) {
	result, skipped, err := c.run(ctx)
	c.skipped = skipped
	if skipped {
		return Result{}, nil
	}
	c.result = &result.Check
	return result, err
}

// Found is what the check found, or nil when it was not asked for, never ran,
// or was skipped.
func (c *Check) Found() *migrator.DriftCheck {
	if c == nil {
		return nil
	}
	return c.result
}

// Skipped reports that the check ran on a target with no applied migration and
// compared nothing, as [Options.SkipWithoutHistory] asks.
func (c *Check) Skipped() bool {
	return c != nil && c.skipped
}

// DriftError is a target whose schema differs from the schema its applied
// history produces. The run applied nothing.
type DriftError struct {
	Check migrator.DriftCheck
}

func (e *DriftError) Error() string {
	return fmt.Sprintf("the database schema differs from the schema its %s, in %d %s, "+
		"so no pending migration was run; first: %s",
		AppliedMigrations(e.Check), len(e.Check.Findings), plural(len(e.Check.Findings), "place", "places"),
		e.Check.Findings[0].Message)
}

// UnavailableError is a drift check that could not decide whether the target
// drifted. It is never a clean check, and the run applied nothing.
type UnavailableError struct {
	Check migrator.DriftCheck
	Err   error
}

func (e *UnavailableError) Error() string {
	return fmt.Sprintf("the drift check could not compare the database with its applied history, "+
		"so no pending migration was run: %s", e.Check.Message)
}

func (e *UnavailableError) Unwrap() error { return e.Err }

func (c *Check) run(ctx context.Context) (Result, bool, error) {
	history, err := c.opts.History.AppliedHistory(ctx)
	if err != nil {
		check := migrator.DriftCheck{Outcome: migrator.DriftUnable, Stage: "history", Reason: "history_read_error", Message: err.Error()}
		if unreplayable, ok := errors.AsType[*migrator.UnreplayableHistoryError](err); ok {
			check.Reason = unreplayable.Reason
		}
		return Result{Check: check}, false, &UnavailableError{Check: check, Err: err}
	}
	check := migrator.DriftCheck{Replayed: history.Versions(), ReplayedKeys: history.VersionKeys()}
	if len(check.Replayed) == 0 {
		check.Replayed, check.ReplayedKeys = nil, nil
	}
	for _, repeatable := range history.Repeatables {
		check.ReplayedRepeatables = append(check.ReplayedRepeatables, repeatable.Identity)
	}
	if c.opts.SkipWithoutHistory && len(check.Replayed) == 0 && len(check.ReplayedRepeatables) == 0 {
		return Result{}, true, nil
	}

	expected, stored, err := c.stored(history)
	if err != nil {
		check.Outcome, check.Stage, check.Reason, check.Message = migrator.DriftUnable, "history", "history_changed", err.Error()
		return Result{Check: check}, false, &UnavailableError{Check: check, Err: err}
	}

	info := c.opts.Conn.Info()
	c.reportScope(info)
	// The selectors that matched nothing join the check whatever it finds, so
	// a drifted or an undecided check says which exclusion left nothing out.
	var unmatched []string
	// replayed is what the applied history creates of the objects compared.
	var replayed *schemamodel.Database
	result, err := shadow.VerifyApplied(c.opts.Selection.ReadContext(ctx, c.opts.Runtime.Selections()), shadow.AppliedVerifyOptions{
		Runtime:           c.opts.Runtime,
		Stored:            stored,
		ShadowDatabaseURL: c.opts.ShadowURL,
		TargetConnection:  c.opts.Conn,
		Migrations:        history.Migrations,
		Repeatables:       history.Repeatables,
		Dialect:           info.Dialect,
		Capabilities:      info.Capabilities,
		Schemas:           c.opts.Selection.Schemas,
		ReadURLScope:      true,
		CompareOptions:    c.compare,
		Scope:             c.scope(&unmatched, &replayed),
		ConnectTimeout:    c.opts.ConnectTimeout,
		Trust:             c.opts.Trust,
		MigrationsEngine:  c.opts.MigrationsEngine,
	})
	check.UnmatchedExclude = unmatched
	if err != nil {
		check.Outcome, check.Stage, check.Reason, check.Message = migrator.DriftUnable, "shadow", "verification_error", err.Error()
		if verification, ok := errors.AsType[*shadow.VerificationError](err); ok {
			check.Stage = verification.Result.Stage
			if len(verification.Result.Mismatches) > 0 {
				check.Reason = verification.Result.Mismatches[0].Kind
			}
		}
		return Result{Check: check}, false, &UnavailableError{Check: check, Err: err}
	}
	check.ExpectedSchema, check.NotPlanned, check.NotCompared = expected, result.NotPlanned, result.NotCompared
	if err := c.opts.DiffPolicy.RefuseUndecidedDrops(c.opts.Runtime, result.Diff, replayed, info.Dialect); err != nil {
		check.Outcome, check.Stage, check.Reason, check.Message = migrator.DriftUnable, "scope", "undecided_drops", err.Error()
		return Result{Check: check}, false, &UnavailableError{Check: check, Err: err}
	}
	switch {
	case len(result.Drift) > 0:
		check.Outcome, check.Findings = migrator.DriftDrifted, findings(result.Drift)
		found := Result{Check: check, Diff: result.Diff}
		if len(result.Undecided) > 0 {
			found.Undecided = findings(result.Undecided)
		}
		return found, false, &DriftError{Check: check}
	case len(result.Undecided) > 0:
		check.Outcome, check.Stage, check.Reason = migrator.DriftUnable, "schema-match", "incomplete_coverage"
		check.Findings = findings(result.Undecided)
		check.Message = fmt.Sprintf("the comparison could not decide on %d %s the applied migrations create; first: %s",
			len(result.Undecided), plural(len(result.Undecided), "object", "objects"), result.Undecided[0].Message)
		return Result{Check: check}, false, &UnavailableError{Check: check}
	default:
		check.Outcome = migrator.DriftClean
		return Result{Check: check}, false, nil
	}
}

// stored is the stored schema of the check, where it has one. The caller chose
// the schema before it held the migration lock, so the history read under the
// lock has to be the one the schema is for.
func (c *Check) stored(history migrator.AppliedHistory) (migrator.ExpectedSchema, *shadow.ReplayedSchema, error) {
	if c.opts.Stored == nil {
		return migrator.ExpectedReplayed, nil, nil
	}
	fingerprint, err := history.Fingerprint()
	if err != nil {
		return "", nil, err
	}
	if fingerprint != c.opts.Stored.Fingerprint {
		return "", nil, errors.New("the applied migrations changed while the check started; run it again")
	}
	return migrator.ExpectedStored, &c.opts.Stored.Schema, nil
}

// reportScope says which schemas the comparison covers, where it does not cover
// the whole database.
func (c *Check) reportScope(info catalog.ServerInfo) {
	out, schemas := c.opts.Selection.Diagnostics, c.opts.Selection.Schemas
	if out == nil {
		return
	}
	if scope := schemaselection.FromURL(info.URL).Scope; len(schemas) == 0 && scope != "" {
		schemas = []string{scope}
	}
	if len(schemas) > 0 {
		fmt.Fprintf(out, "Drift comparison covers schemas %s.\n", strings.Join(schemas, ", "))
	}
}

// FindStored returns the schema that schemas, the file of stored schemas of the
// migration directory, holds for the history reader reads, or a
// [*storedschema.MismatchError] that says why a check needs a shadow database.
// conn is the target, and requested are the schemas the check names.
//
// It runs before the migration lock is taken, because a shadow database is
// provisioned before it too. The check compares the history it reads under the
// lock with the one the schema is for.
func FindStored(
	ctx context.Context, schemas []byte, runtime *engine.Runtime, reader HistoryReader,
	conn *dbschema.DatabaseConnection, requested []string,
) (*storedschema.Stored, error) {
	if schemas == nil {
		return nil, &storedschema.MismatchError{Reason: "the migration directory has no stored schemas"}
	}
	history, err := reader.AppliedHistory(ctx)
	if err != nil {
		return nil, err
	}
	return storedschema.Find(ctx, schemas, runtime.Codecs(), history, conn.Info(), requested)
}

// ExpectedSchemaLine tells a person where the check took the expected schema
// from. It is empty for a check that compared none.
func ExpectedSchemaLine(check migrator.DriftCheck) string {
	switch check.ExpectedSchema {
	case migrator.ExpectedStored:
		return "Expected schema: stored with the migration directory\n"
	case migrator.ExpectedReplayed:
		return "Expected schema: replayed on the shadow database\n"
	}
	return ""
}

// WriteNotCompared tells a person which parts of the objects the check did not
// compare, one line each.
func WriteNotCompared(out io.Writer, check migrator.DriftCheck) {
	for _, reason := range check.NotCompared {
		_, _ = fmt.Fprintf(out, "Not compared: %s\n", reason)
	}
}

// WriteNotPlanned tells a person which orders of enum values the check left out
// of what it counts, one line each.
func WriteNotPlanned(out io.Writer, check migrator.DriftCheck) {
	enumrebuild.ReportKept(out, check.NotPlanned)
}

// Reconcile plans the change that brings a drifted target back to the schema
// its applied history produces: diff, the [Result.Diff] of a drifted check,
// planned and rendered as text for the server info describes. The plan's
// statements are written for a session nobody has opened yet, as `schema
// compare` writes the ones it prints. Nothing runs them, and a person reviews
// them before anything does: a drop of what no applied migration created is
// among them, and the data it holds goes with it. An order of enum values that
// is no drift is in the check's NotPlanned, and not among the statements.
func Reconcile(ctx context.Context, runtime *engine.Runtime, info catalog.ServerInfo, diff *difftypes.SchemaDiff) (planner.RenderedPlan, error) {
	diff, _ = enumrebuild.KeepOrder(diff)
	return planner.GenerateSchemaDiffTextPlan(ctx, runtime, diff, info.Dialect, planext.Options{
		Capabilities: backslashmode.ForLater(info.Capabilities),
		Statements:   planstyle.Statements,
	})
}

// scope applies the selection to both sides of the comparison, the way
// `schema diff --exclude` does, and warns about a selector that matched
// nothing on either side. It stores those selectors in unmatched, in the order
// the warning names them, and still hands the report to the selection's own
// [atlasschema.LiveSelection.Unmatched]. An Include that cannot narrow the
// comparison is left out of it; see [compareEveryObject]. It stores in replayed
// what the selection keeps of the schema the applied history produces.
func (c *Check) scope(unmatched *[]string, replayed **schemamodel.Database) func(
	context.Context, *catalog.Database, *schemamodel.Database,
) (*catalog.Database, *schemamodel.Database, error) {
	info := c.opts.Conn.Info()
	selection := c.opts.Selection
	selection.Names = c.opts.Conn
	selection.HistoryTables = c.opts.MetadataTables
	forward := selection.Unmatched
	selection.Unmatched = func(report atlasfilter.ExcludeReport) {
		*unmatched = selection.ExcludeSources.Ordered(report.Unmatched)
		if forward != nil {
			forward(report)
		}
	}
	return func(ctx context.Context, target *catalog.Database, produced *schemamodel.Database) (*catalog.Database, *schemamodel.Database, error) {
		current, desired, err := selection.Apply(ctx, c.opts.Runtime, info, target, produced)
		if len(selection.Include) > 0 && err != nil {
			var every atlasschema.LiveSelection
			if every, err = compareEveryObject(selection, err); err != nil {
				return nil, nil, err
			}
			current, desired, err = every.Apply(ctx, c.opts.Runtime, info, target, produced)
		}
		*replayed = desired
		return current, desired, err
	}
}

// compareEveryObject answers the failure err of a selection with an Include.
// Where the include selects nothing on either side, as before the migration
// that creates what it names, or leaves out an object a selected one depends
// on, it returns the selection without it and says so on the diagnostics
// stream. Refusing the check would hold back every pending migration over a
// list that says what the schema commands manage. Any other failure is
// returned as it is.
func compareEveryObject(selection atlasschema.LiveSelection, err error) (atlasschema.LiveSelection, error) {
	var empty *atlasfilter.EmptySelectionError
	var crossing *atlasfilter.CrossScopeError
	nothing := errors.As(err, &empty)
	if !nothing && !errors.As(err, &crossing) {
		return selection, err
	}
	if selection.Diagnostics != nil {
		_, _ = fmt.Fprintf(selection.Diagnostics, "Warning: the drift check compared every object: %v\n", err)
	}
	selection.Include, selection.IncludeSource = nil, ""
	if nothing {
		// The exclusions that matched nothing were reported with the include.
		selection.Diagnostics = nil
	}
	return selection, nil
}

func findings(mismatches []shadow.Mismatch) []migrator.DriftFinding {
	found := make([]migrator.DriftFinding, 0, len(mismatches))
	for _, mismatch := range mismatches {
		found = append(found, migrator.DriftFinding{
			Kind: mismatch.Kind, Object: mismatch.Object, Table: mismatch.Table,
			Column: mismatch.Column, Constraint: mismatch.Constraint, Message: mismatch.Message,
		})
	}
	return found
}

// WriteReport tells a person what a drifted check found, one line per
// difference, and what the run did about it under onDrift.
func WriteReport(out io.Writer, check migrator.DriftCheck, onDrift OnDrift) {
	_, _ = fmt.Fprintf(out, "Drift check: the database differs from the schema its %s:\n", AppliedMigrations(check))
	for _, finding := range check.Findings {
		_, _ = fmt.Fprintf(out, "  - %s\n", finding.Message)
	}
	if onDrift == Continue {
		_, _ = fmt.Fprintln(out, "The pending migrations run anyway, because the check is set to continue on drift.")
		return
	}
	_, _ = fmt.Fprintln(out, "No pending migration was run. Bring the database back to its history, "+
		"or record the change in a migration, then run again.")
}

// WriteUnavailable tells a person that a check set to continue could not
// decide whether the target drifted, and that the run went on. A check set to
// refuse reports the same through its [*UnavailableError].
func WriteUnavailable(out io.Writer, check migrator.DriftCheck) {
	_, _ = fmt.Fprintf(out, "Drift check: could not compare the database with its applied history: %s\n", check.Message)
	_, _ = fmt.Fprintln(out, "The pending migrations run anyway, because the check is set to continue on drift.")
}

// AppliedMigrations says what the check replayed, as the subject of the verb
// that ends the phrase: "N applied migrations produce", agreed in number.
func AppliedMigrations(check migrator.DriftCheck) string {
	versions, repeatables := len(check.Replayed), len(check.ReplayedRepeatables)
	if repeatables == 0 {
		return fmt.Sprintf("%d applied %s", versions, plural(versions, "migration produces", "migrations produce"))
	}
	return fmt.Sprintf("%d applied %s and %d repeatable %s produce",
		versions, plural(versions, "migration", "migrations"),
		repeatables, plural(repeatables, "migration", "migrations"))
}

func plural(count int, one, many string) string {
	if count == 1 {
		return one
	}
	return many
}
