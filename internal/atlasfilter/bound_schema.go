package atlasfilter

import (
	"context"
	"slices"

	"ptah.run/catalog"
	"ptah.run/core/platform/identifier"
	"ptah.run/core/schemamodel"
	"ptah.run/internal/mysqlname"
)

// BoundSchema says which exclude selectors are the name of the schema the
// connection is bound to, on a run whose URL names one.
//
// There a selector names what is in the schema: in a database called users,
// `users` is the table users, as in the community binary. A selector that names
// nothing in the schema and is its name leaves out all of it, so that
// `--exclude app` for the database app plans nothing. `app[type=schema]` always
// means the schema, and has no part in this.
//
// Which of the two a selector means depends on both sides of a comparison: a
// table that only the document declares is a table to create, and the database
// must not lose everything it holds because it has no such table yet. So a
// caller that compares decides once, with [Scope.DecideBoundSchema] or
// [Exclusion.DecideBoundSchema]. The zero value is undecided, and a projection
// then decides by the one state it filters.
type BoundSchema struct {
	decided   bool
	selectors []string
}

// Equal reports whether b and other are the same decision.
func (b BoundSchema) Equal(other BoundSchema) bool {
	return b.decided == other.decided && slices.Equal(b.selectors, other.selectors)
}

type boundSchemaKey struct{}

// WithBoundSchema returns a context carrying decision, for the check of a plan
// that was made under it. The check sees the desired state without the excluded
// objects, so it cannot tell that a selector named one of them. An undecided
// value returns ctx.
func WithBoundSchema(ctx context.Context, decision BoundSchema) context.Context {
	if !decision.decided {
		return ctx
	}
	return context.WithValue(ctx, boundSchemaKey{}, decision)
}

// BoundSchemaOf returns the decision ctx carries, or the undecided zero value.
func BoundSchemaOf(ctx context.Context) BoundSchema {
	decision, _ := ctx.Value(boundSchemaKey{}).(BoundSchema)
	return decision
}

// boundRun is the schema the connection of a run is bound to: its names, none
// on a run that covers every schema, and the decision about the selectors.
type boundRun struct {
	names    []string
	decision BoundSchema
}

// decide returns b decided. Each of excluders filters one state of the run,
// under the decision that no selector is the name of the schema, and a selector
// that names an object there keeps that meaning. filters are the parsed
// selectors, and fold the case the target stores a bare name in.
func (b boundRun) decide(
	filters []resourcePattern,
	fold identifier.Fold,
	excluders ...func(boundRun) (ExcludeReport, error),
) (boundRun, error) {
	if b.decision.decided {
		return b, nil
	}
	var selectors []string
	for _, pattern := range filters {
		stored := pattern
		stored.glob = fold.Apply(pattern.glob)
		if len(pattern.types) == 0 && slices.ContainsFunc(b.names, func(name string) bool {
			names := schemaNameCandidates(name)
			return pattern.matches("schema", names...) || stored.matches("schema", names...)
		}) {
			selectors = append(selectors, pattern.raw)
		}
	}
	b.decision = BoundSchema{decided: true}
	for _, exclude := range excluders {
		if len(selectors) == 0 {
			break
		}
		report, err := exclude(b)
		if err != nil {
			return boundRun{}, err
		}
		selectors = slices.DeleteFunc(selectors, func(selector string) bool {
			return !slices.Contains(report.Unmatched, selector)
		})
	}
	b.decision.selectors = selectors
	return b, nil
}

// has reports whether name is a name of the bound schema, as the target reads
// names; see [resourcePattern.folded].
func (b boundRun) has(name string, folded bool) bool {
	return slices.ContainsFunc(b.names, func(bound string) bool {
		return bound == name || folded && mysqlname.Lowered(bound) == mysqlname.Lowered(name)
	})
}

// DecideBoundSchema decides for the states of one comparison, each given as the
// declaration or the read that is filtered under s; see [BoundSchema].
func (s Scope) DecideBoundSchema(declared []*schemamodel.Database, read []*catalog.Database) (BoundSchema, error) {
	filters, err := parsePatterns(s.Exclude, resolvedDepthScope(s.patternScopeSchema()), vocabulary{selections: s.Selections})
	if err != nil {
		// The projection refuses the selector and names the state it filters.
		return BoundSchema{}, nil
	}
	foldPatterns(filters, s.NameFolding)
	excluders := make([]func(boundRun) (ExcludeReport, error), 0, len(declared)+len(read))
	for _, db := range declared {
		excluders = append(excluders, func(bound boundRun) (ExcludeReport, error) {
			_, report, err := ExcludeGeneratedScopeReport(db, s.withBoundSchema(bound.decision))
			return report, err
		})
	}
	for _, db := range read {
		excluders = append(excluders, func(bound boundRun) (ExcludeReport, error) {
			_, report, err := ExcludeDatabaseScopeReport(db, s.withBoundSchema(bound.decision))
			return report, err
		})
	}
	bound, err := s.bound().decide(filters, s.fold(), excluders...)
	return bound.decision, err
}

func (s Scope) withBoundSchema(decision BoundSchema) Scope {
	s.BoundSchema = decision
	return s
}

func (s Scope) bound() boundRun {
	return Naming{DefaultSchema: s.DefaultSchema, RealmRelative: s.RealmRelativePatterns, BoundSchema: s.BoundSchema}.bound()
}

// DecideBoundSchema is [Scope.DecideBoundSchema] for the declaration and the
// read that e filters as naming says. A nil state decides nothing.
func (e Exclusion) DecideBoundSchema(naming Naming, declared *schemamodel.Database, read *catalog.Database) (BoundSchema, error) {
	if !e.Excludes() {
		return BoundSchema{}, nil
	}
	filters, err := parsePatterns(e.patterns, resolvedDepthScope(naming.patternScope()), vocabulary{selections: e.selections})
	if err != nil {
		// The projection refuses the selector and names the state it filters.
		return BoundSchema{}, nil
	}
	foldPatterns(filters, naming.NameFolding)
	bound, err := naming.bound().decide(filters, unquotedFold(naming.Dialect),
		func(bound boundRun) (ExcludeReport, error) {
			naming.BoundSchema = bound.decision
			_, report, err := e.Desired(declared, naming)
			return report, err
		},
		func(bound boundRun) (ExcludeReport, error) {
			naming.BoundSchema = bound.decision
			_, report, err := e.Observed(read, naming)
			return report, err
		},
	)
	return bound.decision, err
}

// bound is the schema the connection is bound to.
func (n Naming) bound() boundRun {
	bound := boundRun{decision: n.BoundSchema}
	if !n.RealmRelative && !n.EverySchema && n.DefaultSchema != "" {
		bound.names = append([]string{n.DefaultSchema}, n.OtherNames...)
	}
	return bound
}
