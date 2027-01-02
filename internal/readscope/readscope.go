// Package readscope says which object kinds a run does not depend on, for a
// schema reader that has to answer for what it could not see.
//
// A comparison reads a missing row as a missing object, so a MySQL-family read
// refuses when the connecting account holds no privilege that shows a kind. A
// run that leaves the kind out, with an exclude selector for example, depends on
// nothing the account cannot see, and that refusal would be false. The selectors
// apply after the read and the read sits behind [ptah.run/catalog.SchemaReader],
// so the fact travels in the context from the run that knows it to the reader
// that needs it.
//
// The zero answer is that a run depends on every kind, so a caller that says
// nothing gets the refusal.
//
// The context also says how a read names what it reports: by default an object
// of the connection's current schema carries no schema, and a run whose
// statements name every schema asks for it with [Qualified], or with
// [FullyQualified] when a connection scoped to one schema must name it too.
//
// A selector can leave out single objects too, and a read that has to send a
// statement naming one object, beyond the catalog queries that list them all,
// asks [Keeps] first and sends nothing for an object the run leaves out.
package readscope

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"strings"
	"sync"

	"ptah.run/core/coverage"
	"ptah.run/core/objectidentity"
	"ptah.run/core/schemaext"
)

// Kind is a family of objects a reader needs a privilege to see.
type Kind string

// The kinds a run can leave out.
const (
	// Tables is base tables with their columns and indexes.
	Tables Kind = "tables"
	// Views is views with their definitions.
	Views Kind = "views"
	// Constraints is primary keys, unique keys, foreign keys and CHECK
	// constraints.
	Constraints Kind = "constraints"
	// Triggers is triggers.
	Triggers Kind = "triggers"
	// Routines is stored functions and procedures.
	Routines Kind = "routines"
	// Events is MySQL-family events. Nothing compares one, so a read that cannot
	// list them says so rather than refuses, and a run that left them out has
	// nothing to say about them.
	Events Kind = "events"
	// Sequences are sequences. No read leaves the kind out whole; it names a
	// sequence to a [Selector].
	Sequences Kind = "sequences"
)

// Owned is the kind that stands for an owner's model, such as a row policy a
// provider owns, among the kinds a run can leave out. A selector that names
// every object of the model leaves it out, as [Without] records, and a reader
// that would need a privilege of its own to list the model's objects then has
// nothing to list: it records the model as not described rather than as
// empty.
func Owned(kind schemaext.Kind) Kind {
	return Kind(kind)
}

type contextKey struct{}

// Without returns ctx saying that the run does not depend on kinds, on top of
// what ctx already says.
func Without(ctx context.Context, kinds ...Kind) context.Context {
	if len(kinds) == 0 {
		return ctx
	}
	current, _ := ctx.Value(contextKey{}).([]Kind)
	return context.WithValue(ctx, contextKey{}, slices.Concat(current, kinds))
}

// Needs reports whether the run ctx belongs to depends on kind.
func Needs(ctx context.Context, kind Kind) bool {
	left, _ := ctx.Value(contextKey{}).([]Kind)
	return !slices.Contains(left, kind)
}

type authoredKey struct{}

// Authored returns ctx saying that the read covers what this run created with
// this account, on a dev database or a shadow database. The account that created
// a trigger, a routine or a constraint is shown it, whatever it holds on the
// database, so the read has nothing to prove about those kinds. It still has to
// answer for what the account was shown: a column list needs a privilege of its
// own, and a view or a routine with another definer comes back without a body.
func Authored(ctx context.Context) context.Context {
	return context.WithValue(ctx, authoredKey{}, true)
}

// IsAuthored reports whether ctx carries [Authored].
func IsAuthored(ctx context.Context) bool {
	authored, _ := ctx.Value(authoredKey{}).(bool)
	return authored
}

type reportKey struct{}

// Report returns ctx saying that no SQL for a target is written from the read and
// no plan is made of it: a command counts or traces what the database holds, a
// cleanup lists what it drops by name, a check of a migration file looks up the
// constraints the file changes, and a rehearsal builds a stand-in on the dev
// database for what a statement needs outside the compared scope. A reader then does not refuse an object because
// Ptah cannot describe all of it, since nothing the object states is lost.
func Report(ctx context.Context) context.Context {
	return context.WithValue(ctx, reportKey{}, true)
}

// IsReport reports whether ctx carries [Report].
func IsReport(ctx context.Context) bool {
	report, _ := ctx.Value(reportKey{}).(bool)
	return report
}

type snapshotKey struct{}

// Snapshot returns ctx saying that the read is written out as a snapshot of
// the database, as a checkpoint writes the schema a replayed history left. A
// snapshot that leaves out a part of the database is a wrong file, not an
// incomplete one, so a reader that would report a part as not inspected,
// because the server refused it a catalog or for any other reason, refuses
// the read instead and names each part. Other reads keep reporting the part
// as not inspected, which a comparison treats as undecided.
//
// A reader that refuses wraps [ErrSnapshotIncomplete].
func Snapshot(ctx context.Context) context.Context {
	return context.WithValue(ctx, snapshotKey{}, true)
}

// ErrSnapshotIncomplete is the error a read marked [Snapshot] wraps when it
// could not establish a part of the database.
var ErrSnapshotIncomplete = errors.New("a snapshot of the database would leave out what the read could not establish")

// IsSnapshot reports whether ctx carries [Snapshot].
func IsSnapshot(ctx context.Context) bool {
	snapshot, _ := ctx.Value(snapshotKey{}).(bool)
	return snapshot
}

type withheldAccessKey struct{}

// WithheldAccessCatalog records access kinds the reader could not inspect
// after replay was confined to a database and barred from changing the access
// catalog. The snapshot writer carries these records into its output.
type WithheldAccessCatalog struct {
	mu  sync.Mutex
	set coverage.Set
}

// AllowWithheldAccessCatalog permits a reader to keep access-catalog refusals
// as coverage records. Other snapshot gaps still require a complete read.
func AllowWithheldAccessCatalog(ctx context.Context) (context.Context, *WithheldAccessCatalog) {
	record := &WithheldAccessCatalog{}
	return context.WithValue(ctx, withheldAccessKey{}, record), record
}

// WithholdAccessCatalog records refused access kinds when the snapshot caller
// permits it. It reports whether the reader may continue with those gaps.
func WithholdAccessCatalog(ctx context.Context, kinds ...coverage.Kind) bool {
	record, _ := ctx.Value(withheldAccessKey{}).(*WithheldAccessCatalog)
	if record == nil {
		return false
	}
	record.mu.Lock()
	defer record.mu.Unlock()
	for _, kind := range kinds {
		record.set = record.set.With(coverage.Refused(kind))
	}
	return true
}

// Coverage returns the access kinds the snapshot reader withheld.
func (r *WithheldAccessCatalog) Coverage() coverage.Set {
	if r == nil {
		return coverage.Set{}
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.set.Normalize()
}

type heldKey struct{}

// HeldObjects is the record of a read told which objects the server held
// before the run ([Held]): the ones the read left out. Its methods are safe
// for concurrent use, since a reader may read parts of a database at once.
type HeldObjects struct {
	held     map[objectidentity.Key]bool
	mu       sync.Mutex
	leftOut  []objectidentity.ID
	recorded map[objectidentity.Key]bool
}

// Held returns ctx saying that the server held subjects before the run, and
// the record of what a read under it leaves out. A read marked [Snapshot]
// describes what the run built, so it leaves such an object out and answers
// for none of them: a checkpoint writes what its replay created, and an object
// that belongs to the server rather than to the database, such as a
// ClickHouse workload entity, survives the reset of the database the replay
// runs on. The caller names what the read left out from the record.
func Held(ctx context.Context, subjects []objectidentity.ID) (context.Context, *HeldObjects) {
	record := &HeldObjects{held: make(map[objectidentity.Key]bool, len(subjects)), recorded: make(map[objectidentity.Key]bool)}
	for _, subject := range subjects {
		record.held[subject.Key()] = true
	}
	return context.WithValue(ctx, heldKey{}, record), record
}

type serverObjectsKey struct{}

// ServerObjects returns ctx saying that a read describes, of the objects that
// belong to the whole server, the ones describes reports true for. It is for a
// dev database a run wrote: what its server holds for another reason is no part
// of what the run built. An object the read leaves out names no role either, so
// a role only such an object names is left out with it.
func ServerObjects(ctx context.Context, describes func(objectidentity.ID) bool) context.Context {
	return context.WithValue(ctx, serverObjectsKey{}, describes)
}

// LeaveOut reports whether ctx carries a [ServerObjects] selection without
// subject, or [Held] naming subject, which then records that the read left
// subject out. A reader calls it for each object of a kind that belongs to the
// server, and leaves out the ones it answers true for.
func LeaveOut(ctx context.Context, subject objectidentity.ID) bool {
	if describes, _ := ctx.Value(serverObjectsKey{}).(func(objectidentity.ID) bool); describes != nil && !describes(subject) {
		return true
	}
	record, _ := ctx.Value(heldKey{}).(*HeldObjects)
	if record == nil || !record.held[subject.Key()] {
		return false
	}
	record.mu.Lock()
	defer record.mu.Unlock()
	if !record.recorded[subject.Key()] {
		record.recorded[subject.Key()] = true
		record.leftOut = append(record.leftOut, subject)
	}
	return true
}

type runCreatedKey struct{}

// RunCreated returns ctx saying that a statement of the run created the objects
// created reports true for. A server may not say itself where an object of its
// own comes from, such as a ClickHouse named collection, which a statement or a
// configuration file can define.
func RunCreated(ctx context.Context, created func(objectidentity.ID) bool) context.Context {
	return context.WithValue(ctx, runCreatedKey{}, created)
}

// CreatedByRun reports whether ctx carries a [RunCreated] that knows subject.
func CreatedByRun(ctx context.Context, subject objectidentity.ID) bool {
	created, _ := ctx.Value(runCreatedKey{}).(func(objectidentity.ID) bool)
	return created != nil && created(subject)
}

// LeftOut returns the objects a read under [Held] left out, in the order the
// read met them. A nil record has none.
func (h *HeldObjects) LeftOut() []objectidentity.ID {
	if h == nil {
		return nil
	}
	h.mu.Lock()
	defer h.mu.Unlock()
	return slices.Clone(h.leftOut)
}

// UnreadPart is a part of the database a read could not establish.
type UnreadPart struct {
	// Part names what the read left out, as "the roles".
	Part string
	// Reason says why, as "the account may not read the access catalog".
	Reason string
	// Grant is what lets the connection's user read the part, as "SELECT on
	// mysql.*", and empty where no grant helps.
	Grant string
}

// SnapshotIncomplete is the error a reader whose read is marked [Snapshot]
// returns when the read could not establish parts, each reader with the same
// shape: engine, [ErrSnapshotIncomplete], then each part with its reason and
// the grant to the connection's user that lets it read the part. It returns
// nil when parts is empty.
func SnapshotIncomplete(engine string, parts []UnreadPart) error {
	if len(parts) == 0 {
		return nil
	}
	described := make([]string, len(parts))
	for i, part := range parts {
		described[i] = part.Part + " (" + part.Reason
		if part.Grant != "" {
			described[i] += "; grant " + part.Grant + " to the connection's user"
		}
		described[i] += ")"
	}
	return fmt.Errorf("%s: %w: %s", engine, ErrSnapshotIncomplete, JoinNames(described))
}

// JoinNames joins names as a list in prose: "a", "a and b", "a, b and c".
func JoinNames(names []string) string {
	if len(names) < 2 {
		return strings.Join(names, "")
	}
	return strings.Join(names[:len(names)-1], ", ") + " and " + names[len(names)-1]
}

type builtKey struct{}

// Built returns ctx saying that the read covers a database this run built
// from a source: a migration directory it replayed there, or a schema it
// created there. What the session that built it gave each object is the
// session's, not the source's; MySQL and MariaDB keep the session's sql_mode
// with each routine and trigger. A read [Authored] marks covers such a
// database too, and [IsBuilt] answers true for it.
//
// Unlike [Authored], Built changes nothing about which objects the read
// covers or what it has to prove, so it fits a read that has to describe
// everything the database holds.
func Built(ctx context.Context) context.Context {
	return context.WithValue(ctx, builtKey{}, true)
}

// IsBuilt reports whether ctx carries [Built] or [Authored].
func IsBuilt(ctx context.Context) bool {
	built, _ := ctx.Value(builtKey{}).(bool)
	return built || IsAuthored(ctx)
}

type qualifiedKey struct{}

// Qualified returns ctx saying that the statements the run plans from a read
// name the schema of every object, so the read names it too: an object of the
// connection's current schema carries that schema rather than none. A
// realm-scoped plan on an engine that resolves names along a search path is
// written that way, as the pinned community binary writes it. A drop or an
// alter takes its name from the read, and from a read that left the current
// schema out it would name the object bare.
//
// A reader honors it only on a connection that resolves a bare name along a
// search path and describes every schema. On a connection scoped to one schema
// a bare name resolves where the read found the object, and a reader that names
// every object by its schema anyway has nothing to change.
func Qualified(ctx context.Context) context.Context {
	return context.WithValue(ctx, qualifiedKey{}, true)
}

// IsQualified reports whether ctx carries [Qualified].
func IsQualified(ctx context.Context) bool {
	qualified, _ := ctx.Value(qualifiedKey{}).(bool)
	return qualified
}

type fullyQualifiedKey struct{}

// FullyQualified returns ctx asking a read to name every object's schema,
// including on a connection scoped to one schema. A migration file needs
// those names even when its planning URL pins search_path: PostgreSQL still
// searches pg_catalog before that schema for a bare reference.
func FullyQualified(ctx context.Context) context.Context {
	return context.WithValue(Qualified(ctx), fullyQualifiedKey{}, true)
}

// IsFullyQualified reports whether ctx asks for qualified names even on a
// connection scoped to one schema.
func IsFullyQualified(ctx context.Context) bool {
	qualified, _ := ctx.Value(fullyQualifiedKey{}).(bool)
	return qualified
}

type unqualifiedCurrentKey struct{}

// UnqualifiedCurrent returns ctx asking a read to leave the schema out of each
// object of the connection's current schema, also where the read covers the
// dialect's default schema beside it. A run asks for it that creates the objects
// in the default schema of another database, where a query then finds them
// without a schema.
func UnqualifiedCurrent(ctx context.Context) context.Context {
	return context.WithValue(ctx, unqualifiedCurrentKey{}, true)
}

// IsUnqualifiedCurrent reports whether ctx carries [UnqualifiedCurrent].
func IsUnqualifiedCurrent(ctx context.Context) bool {
	unqualified, _ := ctx.Value(unqualifiedCurrentKey{}).(bool)
	return unqualified
}

// Object is one object a read found, named as the read reports it.
type Object struct {
	// Kind is the object's kind.
	Kind Kind
	// Schema is the schema the read names the object with, and "" for an
	// object the read leaves unqualified.
	Schema string
	// Table is the table a trigger belongs to, and "" for an object of any
	// other kind.
	Table string
	// Name is the object's name.
	Name string
}

// Read is what a reader asks a [Selector] about: the objects it found on a
// connection of Dialect, where Current names the schema whose objects the
// read leaves unqualified, and "" for a read that qualifies every object.
// Objects holds the ones it may send a statement for and every object a
// selector could name to keep or leave out one of them: a trigger leaves with
// its table. FoldsNames says the server compares database and table names
// without regard to case, as a MySQL or MariaDB server started with
// lower_case_table_names 1 or 2 does, so a selector meets a name in every
// letter case the server lowers to one; false meets each name as written.
type Read struct {
	Dialect    string
	Current    string
	Objects    []Object
	FoldsNames bool
	// DevNamesMatch reports that a dev or a shadow database of the engine names
	// the read's objects as the target does, so the selectors are asked about a
	// read marked [Authored] too. A MySQL database is a schema of its own name
	// there, and a selector that counts it names another one.
	DevNamesMatch bool
}

// Selector reports, for each object of a read, whether the run keeps it. It
// answers true where it cannot tell, since a read that leaves out an object
// the run keeps describes it wrong.
type Selector func(read Read) []bool

type selectorsKey struct{}

// Selecting returns ctx saying that the run keeps only the objects selector
// keeps, on top of what ctx already says. A nil selector leaves ctx as it
// was.
func Selecting(ctx context.Context, selector Selector) context.Context {
	if selector == nil {
		return ctx
	}
	current, _ := ctx.Value(selectorsKey{}).([]Selector)
	return context.WithValue(ctx, selectorsKey{}, append(slices.Clip(current), selector))
}

// Keeps reports, for each object of read, whether the run ctx belongs to
// keeps it: every selector [Selecting] gave keeps it. Where none was given,
// and in a read ctx marks [Authored], it keeps every object. A read of what
// the run created names that database the way the run names its own, which
// is not always the way the selectors count, and an object there is the
// run's own to read. [Read.DevNamesMatch] says where it is.
func Keeps(ctx context.Context, read Read) []bool {
	kept := make([]bool, len(read.Objects))
	for index := range kept {
		kept[index] = true
	}
	if IsAuthored(ctx) && !read.DevNamesMatch {
		return kept
	}
	selectors, _ := ctx.Value(selectorsKey{}).([]Selector)
	for _, selector := range selectors {
		answer := selector(read)
		for index := range kept {
			kept[index] = kept[index] && (index >= len(answer) || answer[index])
		}
	}
	return kept
}
