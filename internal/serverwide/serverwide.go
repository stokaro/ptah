// Package serverwide tells the objects of a whole database server that a run
// writes, such as a ClickHouse settings profile, from the ones the server holds
// for another reason.
//
// A dev database shares its server with other databases, and so does a target.
// What an administrator keeps there is part of neither the migration history a
// dev database replays nor the schema a plan is made for. Read as if it were, it
// drifts from a history that never created it, and a rehearsal creates the
// target's objects on the dev server.
package serverwide

import (
	"context"
	"errors"
	"fmt"
	"maps"
	"slices"
	"strings"

	"ptah.run/catalog"
	"ptah.run/core/coverage"
	"ptah.run/core/objectidentity"
	"ptah.run/core/schemaext"
	"ptah.run/core/sqlutil"
	"ptah.run/internal/dialectlexer"
	"ptah.run/internal/lexer"
	"ptah.run/internal/readscope"
)

// Run is what a run does with the objects of a server: the statements it sends,
// and the objects its schema declares. The zero value is a run nothing is known
// of.
type Run struct {
	known      bool
	statements []statement
	declared   map[objectidentity.Key]bool
}

// statement is one statement, or the text of several, without its comments.
type statement struct {
	// words are the words in upper case with one space around each.
	words string
	// names are the names and the strings, without their quotes.
	names map[string]bool
	text  string
}

// Of returns the run of a dialect that sends statements, each of them one
// statement or a file of them.
func Of(dialect string, statements []string) Run {
	return Run{known: true}.And(dialect, statements)
}

// And returns r with more statements.
func (r Run) And(dialect string, statements []string) Run {
	r.statements = slices.Clone(r.statements)
	for _, source := range statements {
		// A semicolon inside a literal cuts a statement behind the words that
		// name its object, which a definition opens with.
		for text := range strings.SplitSeq(sqlutil.StripCommentsForDialect(source, dialect), ";") {
			if strings.TrimSpace(text) != "" {
				r.statements = append(r.statements, read(dialect, text))
			}
		}
	}
	r.known = true
	return r
}

// Declaring returns r for a schema that declares objects. A dev server can hold
// one of them before the run, and the run then sends no statement for it.
func (r Run) Declaring(objects schemaext.Objects) (Run, error) {
	all, err := objects.All()
	if err != nil {
		return Run{}, err
	}
	r.declared = maps.Clone(r.declared)
	if r.declared == nil {
		r.declared = make(map[objectidentity.Key]bool, len(all))
	}
	for _, object := range all {
		r.declared[object.Ref.Key()] = true
	}
	r.known = true
	return r, nil
}

func read(dialect, text string) statement {
	names := make(map[string]bool)
	scan := lexer.NewLexerWithOptions(text, dialectlexer.Options(dialect))
	for token := scan.NextToken(); token.Type != lexer.TokenEOF; token = scan.NextToken() {
		if token.Type == lexer.TokenIdentifier || token.Type == lexer.TokenString {
			names[strings.Trim(token.Value, "`\"'")] = true
		}
	}
	return statement{words: " " + strings.ToUpper(strings.Join(strings.Fields(text), " ")) + " ", names: names, text: text}
}

// writes reports whether the statement holds the words that name an object of
// kind in its DDL. A statement that holds them for another reason counts as
// well, and the run then depends on more than it needs.
func (s statement) writes(kind schemaext.ServerObjectKind) bool {
	return slices.ContainsFunc(kind.Statements, func(words string) bool { return strings.Contains(s.words, " "+words+" ") })
}

// namesObject reports whether the statement holds name, quoted or not. A name
// with a character a quoted name escapes counts where its parts stand.
func (s statement) namesObject(name string) bool {
	if !strings.ContainsAny(name, "`\"'\\") {
		return s.names[name]
	}
	parts := strings.FieldsFunc(name, func(char rune) bool { return strings.ContainsRune("`\"'\\", char) })
	return !slices.ContainsFunc(parts, func(part string) bool { return !strings.Contains(s.text, part) })
}

// WritesKind reports whether a statement of the run is about an object of kind.
func (r Run) WritesKind(kind schemaext.ServerObjectKind) bool {
	return slices.ContainsFunc(r.statements, func(s statement) bool { return s.writes(kind) })
}

// Writes reports whether the run declares the object ref of kind, or a
// statement about an object of kind names it.
func (r Run) Writes(kind schemaext.ServerObjectKind, ref objectidentity.ID) bool {
	return r.declared[ref.Key()] ||
		slices.ContainsFunc(r.statements, func(s statement) bool { return s.writes(kind) && s.namesObject(ref.Name.Source) })
}

// ReadContext returns ctx for a read of the database the run wrote: of the
// objects of kinds it describes the ones the run writes, and leaves out the ones
// the server holds for another reason. A run nothing is known of leaves ctx as
// it is.
func (r Run) ReadContext(ctx context.Context, kinds []schemaext.ServerObjectKind) context.Context {
	if !r.known || len(kinds) == 0 {
		return ctx
	}
	return readscope.ServerObjects(ctx, r.keeps(kinds))
}

// keeps reports the objects outside kinds, and those of kinds the run writes.
func (r Run) keeps(kinds []schemaext.ServerObjectKind) func(objectidentity.ID) bool {
	return func(ref objectidentity.ID) bool {
		index := slices.IndexFunc(kinds, func(kind schemaext.ServerObjectKind) bool { return kind.Model == schemaext.Kind(ref.Kind) })
		return index < 0 || r.Writes(kinds[index], ref)
	}
}

// WithWrittenKinds returns database without the objects of each of kinds no
// statement of the run is about, and without what the read knows of those
// kinds: its coverage and its not-described records. The caller's database is
// not changed.
func (r Run) WithWrittenKinds(database *catalog.Database, kinds []schemaext.ServerObjectKind) *catalog.Database {
	return r.split(database, kinds, func(kind schemaext.ServerObjectKind) bool { return !r.WritesKind(kind) })
}

// WithWrittenObjects is [Run.WithWrittenKinds] without the other objects of the
// kinds that stay either: the target a rehearsal of the run recreates on a dev
// server. A role that only an object left out names is left out with it.
func (r Run) WithWrittenObjects(database *catalog.Database, kinds []schemaext.ServerObjectKind) (*catalog.Database, error) {
	if database == nil || len(kinds) == 0 {
		return database, nil
	}
	result := *r.WithWrittenKinds(database, kinds)
	kept := r.keeps(kinds)
	result.FeatureObjects = result.FeatureObjects.Select(kept)
	unneeded, err := namedRoles(database.FeatureObjects.Select(func(ref objectidentity.ID) bool { return !kept(ref) }))
	if err != nil || len(unneeded) == 0 {
		return &result, err
	}
	needed, err := namedRoles(result.FeatureObjects)
	if err != nil {
		return nil, err
	}
	for _, grant := range database.Grants {
		needed[grant.Role] = true
	}
	for _, edge := range database.RoleMemberships {
		needed[edge.Role], needed[edge.Member] = true, true
	}
	result.Roles = slices.DeleteFunc(slices.Clone(database.Roles), func(role catalog.Role) bool {
		return unneeded[role.Name] && !needed[role.Name] &&
			!slices.ContainsFunc(r.statements, func(s statement) bool { return s.namesObject(role.Name) })
	})
	return &result, nil
}

// namedRoles are the roles objects name.
func namedRoles(objects schemaext.Objects) (map[string]bool, error) {
	all, err := objects.All()
	if err != nil {
		return nil, err
	}
	names := make(map[string]bool)
	for _, object := range all {
		if namer, ok := object.Value.(schemaext.RoleNamer); ok {
			for _, name := range namer.NamedRoles() {
				names[name] = true
			}
		}
	}
	return names, nil
}

// WithUnwritten returns rehearsed, a read of the dev database a rehearsal of the
// run left, with the objects of kinds that target holds and the run does not
// write. The run leaves them on the target as they are, and the rehearsal did
// not create them on the dev server.
func (r Run) WithUnwritten(rehearsed, target *catalog.Database, kinds []schemaext.ServerObjectKind) (*catalog.Database, error) {
	if rehearsed == nil || target == nil || len(kinds) == 0 {
		return rehearsed, nil
	}
	result := *r.WithWrittenKinds(rehearsed, kinds)
	kept := r.keeps(kinds)
	result.FeatureObjects = result.FeatureObjects.Select(kept)
	objects, err := result.FeatureObjects.Merge(target.FeatureObjects.Select(func(ref objectidentity.ID) bool { return !kept(ref) }))
	if err != nil {
		return nil, err
	}
	result.FeatureObjects = objects
	untouched := make(map[schemaext.Kind]bool)
	for _, kind := range kinds {
		untouched[kind.Model] = !r.WritesKind(kind)
	}
	result.FeatureCoverage, err = result.FeatureCoverage.Combine(selectKinds(target.FeatureCoverage, func(kind schemaext.Kind) bool { return untouched[kind] }))
	return &result, err
}

// ErrUnread is returned for a run whose database the connection's account cannot
// read back: it writes an object of a kind the account may not list.
var ErrUnread = errors.New("the account cannot read back what the run writes")

// RefuseUnread returns an error that wraps [ErrUnread] where the run declares or
// writes an object of one of kinds and read, a read of the database it wrote,
// says that the account could not list the kind. Without it a document made from
// the read leaves the object out, and a comparison with it says nothing.
func (r Run) RefuseUnread(read *catalog.Database, kinds []schemaext.ServerObjectKind) error {
	for _, kind := range kinds {
		if !r.declaresKind(kind) && !r.WritesKind(kind) {
			continue
		}
		for _, record := range read.FeatureCoverage.KindRecords() {
			if knowledge := record.Knowledge.Unscoped(); record.Model.Kind == kind.Model && knowledge.State == schemaext.Uninspected {
				return fmt.Errorf("%w: the run writes a %s, and %s", ErrUnread, strings.ToLower(strings.Join(kind.Statements, " or ")), knowledge.Reason)
			}
		}
	}
	return nil
}

func (r Run) declaresKind(kind schemaext.ServerObjectKind) bool {
	for key := range r.declared {
		if schemaext.Kind(key.Kind()) == kind.Model {
			return true
		}
	}
	return false
}

// split returns database without the objects of each of kinds leaves reports,
// and without what the read knows of them.
func (r Run) split(database *catalog.Database, kinds []schemaext.ServerObjectKind, leaves func(schemaext.ServerObjectKind) bool) *catalog.Database {
	left := make(map[schemaext.Kind]bool)
	notDescribed := make(map[coverage.Kind]bool)
	for _, kind := range kinds {
		if leaves(kind) {
			left[kind.Model], notDescribed[kind.NotDescribed] = true, true
		}
	}
	if len(left) == 0 {
		return database
	}
	result := *database
	result.NotDescribed.Objects = slices.DeleteFunc(slices.Clone(database.NotDescribed.Objects), func(record coverage.Object) bool { return notDescribed[record.Kind] })
	keep := func(ref objectidentity.ID) bool { return !left[schemaext.Kind(ref.Kind)] }
	result.FeatureObjects, result.PlanningContextObjects = database.FeatureObjects.Select(keep), database.PlanningContextObjects.Select(keep)
	stays := func(kind schemaext.Kind) bool { return !left[kind] }
	result.FeatureCoverage = selectKinds(database.FeatureCoverage, stays)
	result.PlanningContextCoverage = selectKinds(database.PlanningContextCoverage, stays)
	return &result
}

// selectKinds is known with its records of the kinds keep reports.
func selectKinds(known schemaext.Coverage, keep func(schemaext.Kind) bool) schemaext.Coverage {
	var kept []schemaext.Kind
	for _, record := range known.KindRecords() {
		if keep(record.Model.Kind) {
			kept = append(kept, record.Model.Kind)
		}
	}
	return known.SelectKinds(kept)
}
