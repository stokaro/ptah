// Package mysqlsecondary owns what a MySQL table states about a secondary
// engine, the analytics engine a MySQL HeatWave table names with
// `SECONDARY_ENGINE = RAPID`, and the columns it keeps out of that engine with
// `NOT SECONDARY`. It holds the two facets with their codecs, the sources that
// declare them, and every stage's service, which engine/builtin registers on
// the mysql target. MariaDB has neither clause.
//
// A declaration that leaves a clause out does not say the table has none: the
// comparison keeps the engine and the column exclusions the server holds, so
// a source that cannot spell them never removes them. SECONDARY_ENGINE = NULL
// and a column's `secondary = true` state that there is none, and are planned.
// Ptah never loads a table into the engine and never unloads one.
package mysqlsecondary

import (
	"fmt"
	"strings"

	"ptah.run/core/platform"
	"ptah.run/core/schemaext"
	"ptah.run/internal/sqlident"
)

// Owner is the provider identity under which the bundled runtime registers
// the models, the MySQL family's.
const Owner = "ptah.run/mysql"

// EngineKind identifies the secondary engine of one table, its
// `SECONDARY_ENGINE` option.
const EngineKind schemaext.Kind = "ptah.run/mysql/secondary-engine"

// ColumnKind identifies whether one column belongs to the secondary engine of
// its table. A column does unless it states `NOT SECONDARY`.
const ColumnKind schemaext.Kind = "ptah.run/mysql/secondary-column"

// Targets are the targets the facets belong to. A source binds them to these,
// so a schema written for several engines leaves them out elsewhere.
func Targets() []string { return []string{platform.MySQL} }

// DesiredEngine is the secondary engine a declaration states for a table. An
// empty Engine states that the table has none, as SECONDARY_ENGINE = NULL
// does; a table that says nothing holds no facet.
type DesiredEngine struct {
	// Engine is the engine's name as written, such as RAPID. Names compare
	// without regard to case.
	Engine string `json:"engine"`
}

// ObservedEngine is the secondary engine a read found a table naming. An
// empty Engine is a table without one, which only a converted declaration
// holds: a read records no facet for it.
type ObservedEngine struct {
	Engine string `json:"engine"`
}

// DesiredColumn is what a declaration states about one column: Excluded keeps
// it out of the secondary engine, and false puts it back.
type DesiredColumn struct {
	Excluded bool `json:"excluded"`
}

// ObservedColumn is what a read found for one column. A read records only an
// excluded one.
type ObservedColumn struct {
	Excluded bool `json:"excluded"`
}

// Kind returns the secondary engine identity.
func (*DesiredEngine) Kind() schemaext.Kind { return EngineKind }

// Kind returns the secondary engine identity.
func (*ObservedEngine) Kind() schemaext.Kind { return EngineKind }

// Kind returns the column exclusion identity.
func (*DesiredColumn) Kind() schemaext.Kind { return ColumnKind }

// Kind returns the column exclusion identity.
func (*ObservedColumn) Kind() schemaext.Kind { return ColumnKind }

// Clone returns an independent declaration. A nil receiver remains typed nil.
func (v *DesiredEngine) Clone() schemaext.Value { return cloneOf(v) }

// Clone returns an independent observation. A nil receiver remains typed nil.
func (v *ObservedEngine) Clone() schemaext.Value { return cloneOf(v) }

// Clone returns an independent declaration. A nil receiver remains typed nil.
func (v *DesiredColumn) Clone() schemaext.Value { return cloneOf(v) }

// Clone returns an independent observation. A nil receiver remains typed nil.
func (v *ObservedColumn) Clone() schemaext.Value { return cloneOf(v) }

// cloneOf copies a value that holds no reference, and returns nil for nil.
func cloneOf[T any](v *T) *T {
	if v == nil {
		return nil
	}
	return new(*v)
}

// Equal compares declarations as written.
func (v *DesiredEngine) Equal(other schemaext.Value) bool { return equalTo(v, other) }

// Equal compares observations as read.
func (v *ObservedEngine) Equal(other schemaext.Value) bool { return equalTo(v, other) }

// Equal compares declarations as written.
func (v *DesiredColumn) Equal(other schemaext.Value) bool { return equalTo(v, other) }

// Equal compares observations as read.
func (v *ObservedColumn) Equal(other schemaext.Value) bool { return equalTo(v, other) }

// equalTo compares v with a value of any model: another type is different,
// and nil equals only nil.
func equalTo[T comparable](v *T, other schemaext.Value) bool {
	w, ok := any(other).(*T)
	if !ok || v == nil || w == nil {
		return ok && v == nil && w == nil
	}
	return *v == *w
}

// ExcludedFromSecondaryEngine reports whether the column states that it is
// kept out of the secondary engine on target. The common column comparison
// reads it, since only a MODIFY COLUMN with the whole definition changes it.
func (v *DesiredColumn) ExcludedFromSecondaryEngine(target string) bool {
	return v != nil && v.Excluded && platform.NormalizeDialect(target) == platform.MySQL
}

// ExcludedFromSecondaryEngine reports whether the server keeps the column out
// of the secondary engine.
func (v *ObservedColumn) ExcludedFromSecondaryEngine(target string) bool {
	return v != nil && v.Excluded && platform.NormalizeDialect(target) == platform.MySQL
}

// ValidateDesiredEngine refuses nil and a name no statement can write: one
// with surrounding white space, a NUL byte or more than 64 characters. An
// empty name is valid and states that the table has no secondary engine.
func ValidateDesiredEngine(v *DesiredEngine) error {
	if v == nil {
		return invalid(EngineKind, schemaext.Desired, "nil MySQL secondary engine declaration")
	}
	return validEngine(schemaext.Desired, v.Engine)
}

// ValidateObservedEngine refuses what [ValidateDesiredEngine] refuses.
func ValidateObservedEngine(v *ObservedEngine) error {
	if v == nil {
		return invalid(EngineKind, schemaext.Observed, "nil MySQL secondary engine observation")
	}
	return validEngine(schemaext.Observed, v.Engine)
}

func validEngine(representation schemaext.Representation, name string) error {
	if name != strings.TrimSpace(name) || strings.ContainsRune(name, 0) || len([]rune(name)) > 64 {
		return invalid(EngineKind, representation, fmt.Sprintf("MySQL secondary engine %q is not an engine name", name))
	}
	return nil
}

// ValidateDesiredColumn refuses nil.
func ValidateDesiredColumn(v *DesiredColumn) error {
	if v == nil {
		return invalid(ColumnKind, schemaext.Desired, "nil MySQL secondary column declaration")
	}
	return nil
}

// ValidateObservedColumn refuses nil.
func ValidateObservedColumn(v *ObservedColumn) error {
	if v == nil {
		return invalid(ColumnKind, schemaext.Observed, "nil MySQL secondary column observation")
	}
	return nil
}

func invalid(kind schemaext.Kind, representation schemaext.Representation, message string) error {
	return &schemaext.InvalidModelError{Kind: kind, Representation: representation, Message: message}
}

// Engine returns the secondary engine facets state, declared or read, and
// false where they state nothing.
func Engine(facets schemaext.Facets) (string, bool, error) {
	value, found, err := facets.Get(EngineKind)
	if err != nil || !found {
		return "", false, err
	}
	switch typed := value.(type) {
	case *DesiredEngine:
		if err := ValidateDesiredEngine(typed); err != nil {
			return "", false, err
		}
		return typed.Engine, true, nil
	case *ObservedEngine:
		if err := ValidateObservedEngine(typed); err != nil {
			return "", false, err
		}
		return typed.Engine, true, nil
	}
	return "", false, fmt.Errorf("%w: facet %q has unexpected type %T", schemaext.ErrInvalidValue, EngineKind, value)
}

// Column returns whether facets keep their column out of the secondary
// engine, declared or read, and false as its second result where they state
// nothing.
func Column(facets schemaext.Facets) (excluded, stated bool, err error) {
	value, found, err := facets.Get(ColumnKind)
	if err != nil || !found {
		return false, false, err
	}
	switch typed := value.(type) {
	case *DesiredColumn:
		if err := ValidateDesiredColumn(typed); err != nil {
			return false, false, err
		}
		return typed.Excluded, true, nil
	case *ObservedColumn:
		if err := ValidateObservedColumn(typed); err != nil {
			return false, false, err
		}
		return typed.Excluded, true, nil
	}
	return false, false, fmt.Errorf("%w: facet %q has unexpected type %T", schemaext.ErrInvalidValue, ColumnKind, value)
}

// WithDesiredEngine returns facets with a declaration of the table's
// secondary engine added, bound to [Targets]. Empty states that the table has
// none. A collection that already holds the kind is refused.
func WithDesiredEngine(facets schemaext.Facets, engine string) (schemaext.Facets, error) {
	declared := &DesiredEngine{Engine: engine}
	if err := ValidateDesiredEngine(declared); err != nil {
		return schemaext.Facets{}, err
	}
	return withScoped(facets, declared)
}

// WithObservedEngine returns facets with the secondary engine a read found
// added, bound to [Targets]. Empty adds nothing.
func WithObservedEngine(facets schemaext.Facets, engine string) (schemaext.Facets, error) {
	if engine == "" {
		return facets, nil
	}
	observed := &ObservedEngine{Engine: engine}
	if err := ValidateObservedEngine(observed); err != nil {
		return schemaext.Facets{}, err
	}
	return withScoped(facets, observed)
}

// WithDesiredColumn returns facets with a declaration added that keeps the
// column out of the secondary engine, or puts it back, bound to [Targets].
func WithDesiredColumn(facets schemaext.Facets, excluded bool) (schemaext.Facets, error) {
	return withScoped(facets, &DesiredColumn{Excluded: excluded})
}

// WithObservedExclusion returns facets with the observation of a column the
// server keeps out of the secondary engine added, bound to [Targets].
func WithObservedExclusion(facets schemaext.Facets) (schemaext.Facets, error) {
	return withScoped(facets, &ObservedColumn{Excluded: true})
}

func withScoped(facets schemaext.Facets, value schemaext.Value) (schemaext.Facets, error) {
	result, err := facets.With(value)
	if err != nil {
		return schemaext.Facets{}, err
	}
	return result.WithTargetScope(value.Kind(), Targets()...)
}

// EngineSQL is the name of a secondary engine as SQL: NULL for none, a plain
// name bare, and any other in backquotes.
func EngineSQL(engine string) string {
	if engine == "" {
		return "NULL"
	}
	plain := !strings.EqualFold(engine, "NULL")
	for i, r := range engine {
		letter := r == '_' || r >= 'a' && r <= 'z' || r >= 'A' && r <= 'Z'
		plain = plain && (letter || i > 0 && r >= '0' && r <= '9')
	}
	if plain {
		return engine
	}
	return sqlident.Quote(platform.MySQL, engine)
}
