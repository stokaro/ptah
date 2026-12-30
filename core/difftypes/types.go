// Package difftypes defines the schema difference model (SchemaDiff and the
// per-object diffs for tables, columns, enums, functions, triggers, RLS
// policies, roles, and grants) produced by schemadiff and consumed by the
// migration planner.
//
// The name is unambiguous on purpose: `types` would denote two packages in
// adjacent pipeline stages, this one and catalog, and a reader of an import
// line could not tell which was meant.
package difftypes

import (
	"cmp"
	"encoding/json"
	"fmt"
	"maps"
	"slices"
	"strings"

	"ptah.run/catalog"
	"ptah.run/core/coverage"
	"ptah.run/core/objectidentity"
	"ptah.run/core/platform/identifier"
	"ptah.run/core/schemacapture"
	"ptah.run/core/schemaext"
	"ptah.run/core/schemamodel"
	"ptah.run/core/schemapreparation"
	"ptah.run/internal/deporder"
	"ptah.run/internal/objectlookup"
	"ptah.run/internal/schemaprep"
	"ptah.run/internal/tableref"
)

// ViewChanges is a set of views one change applies to, carrying each one's
// body and not only its name.
//
// Its name IS the identity: schemamodel.View has no Schema field, because the
// parser folds a declared schema into the name, so a carried view's Name is
// already the qualified spelling.
//
// Its rule is the check option. The catalog reports a word -- NONE, LOCAL,
// CASCADED, or an equivalent a dialect chose -- where the model has two bools,
// and the read is routed by [sqlutil.CheckOptionRequestsCheck] and
// [sqlutil.CheckOptionIsLocal] so the comparison and the conversion cannot
// answer it differently.
//
// See [ColumnChanges] for why both sides carry the operand and why the wire
// shape does not change.
type ViewChanges []schemamodel.View

// MarshalJSON writes the names alone, the shape `views_added` and
// `views_removed` have always had.
func (v ViewChanges) MarshalJSON() ([]byte, error) {
	if v == nil {
		return []byte("null"), nil
	}
	return json.Marshal(v.Names())
}

// Names is the view names this change applies to.
func (v ViewChanges) Names() []string {
	if v == nil {
		return nil
	}
	names := make([]string, 0, len(v))
	for _, view := range v {
		names = append(names, view.Name)
	}
	return names
}

// MaterializedViewChanges is a set of materialized views one change applies to,
// carrying each one's body and not only its name.
//
// catalog.MaterializedView and schemamodel.MaterializedView hold the same
// fields, including the refresh schedule, which is the ast type on both sides
// rather than a copy of it.
//
// See [ViewChanges] for why the name is the identity here, and [ColumnChanges]
// for why the wire shape does not change.
type MaterializedViewChanges []schemamodel.MaterializedView

// MarshalJSON writes the names alone, the shape `materialized_views_added` and
// `materialized_views_removed` have always had.
func (m MaterializedViewChanges) MarshalJSON() ([]byte, error) {
	if m == nil {
		return []byte("null"), nil
	}
	return json.Marshal(m.Names())
}

// Names is the materialized view names this change applies to.
func (m MaterializedViewChanges) Names() []string {
	if m == nil {
		return nil
	}
	names := make([]string, 0, len(m))
	for _, view := range m {
		names = append(names, view.Name)
	}
	return names
}

// ColumnChanges is a set of columns one table change applies to, carrying each
// one's definition and not only its name.
//
// `ALTER TABLE ... ADD COLUMN` needs the type, the nullability, the default and
// everything else a column declares. None of that is recoverable from a name
// without reaching back into the desired schema for it, which is a lookup that
// plans nothing when it fails to match.
//
// Both sides carry, and they have to: `reverseTableDiffs` swaps the added and
// removed lists to build a down migration, so a rollback that restores a
// dropped column reads its definition out of what the REMOVAL carried. A
// removed column is absent from the desired schema by definition, so the
// comparison describes it from the catalog through
// [ptah.run/internal/catalogfield.Field].
//
// A removal carries the column and NOT its keys. See [TableDiff.ColumnsRemoved].
//
// JSON contains only names; the complete definitions stay in memory for planning.
type ColumnChanges []schemamodel.Field

// MarshalJSON writes the names alone, the shape `columns_added` and
// `columns_removed` have always had.
func (c ColumnChanges) MarshalJSON() ([]byte, error) {
	if c == nil {
		return []byte("null"), nil
	}
	return json.Marshal(c.Names())
}

// Names is the column names this change applies to.
func (c ColumnChanges) Names() []string {
	if c == nil {
		return nil
	}
	names := make([]string, 0, len(c))
	for _, column := range c {
		names = append(names, column.Name)
	}
	return names
}

// RoleChanges is a set of roles one change applies to, carrying each one's
// attributes and not only its name.
//
// `CREATE ROLE` takes LOGIN, SUPERUSER, CREATEDB, CREATEROLE, INHERIT and
// REPLICATION, none of which a name carries.
//
// Removals carry too, because `reverseSchemaDiff` swaps the two lists to build
// a down migration and they have to be one type. The comparison itself never
// fills the removal list -- see [compare.Roles], which declines to plan a
// `DROP ROLE` nobody asked for -- so a removal reaching a planner came from
// that reversal, where it started as an addition and carried its attributes.
//
// The wire is unchanged, and here that is a property worth naming rather than
// a compatibility note: [schemamodel.Role] carries a Password, and the name
// list this marshals to does not. A role's password does not reach a migration
// document.
type RoleChanges []schemamodel.Role

// MarshalJSON writes the names alone, the shape `roles_added` and
// `roles_removed` have always had. A role's attributes -- its password among
// them -- stay in memory.
func (r RoleChanges) MarshalJSON() ([]byte, error) {
	if r == nil {
		return []byte("null"), nil
	}
	return json.Marshal(r.Names())
}

// Names is the role names this change applies to.
func (r RoleChanges) Names() []string {
	if r == nil {
		return nil
	}
	names := make([]string, 0, len(r))
	for _, role := range r {
		names = append(names, role.Name)
	}
	return names
}

// RoutineChange is one routine a change applies to: its declaration, and the
// argument list a DROP addresses it by.
//
// The two are separate because they are different facts. `Parameters` is what
// the author wrote -- names, defaults, OUT arguments and all -- and `Signature`
// is what identifies an overload to `DROP FUNCTION`. PostgreSQL answers a bare
// name with `function name "f" is not unique` whenever a schema holds more than
// one, and `IF EXISTS` does not help, because the refusal is about ambiguity
// rather than existence (stokaro/ptah#2296).
//
// A reader that had only the declaration would have to guess between them, and
// [ptah.run/catalog.Function.IdentityArguments] says why guessing is
// wrong: the two differ exactly where an author wrote a name or a default.
type RoutineChange struct {
	schemamodel.Function

	// Signature is the argument list this routine is addressed by, nil when no
	// producer established one.
	//
	// Nil and an empty list are different, and the statement spells them
	// differently: an empty list addresses the routine of this name that takes
	// no arguments, and nil leaves the DROP naming the routine alone. See
	// [ptah.run/catalog.Function.DropIdentity].
	Signature *string
}

// String names the routine and its arguments for schema comparison reports.
// It prefers the established overload signature to the declared parameters.
func (r RoutineChange) String() string {
	args := r.Parameters
	if r.Signature != nil {
		args = *r.Signature
	}
	return r.Name + "(" + args + ")"
}

// FunctionChanges is a set of routines one change applies to, carrying each
// one's declaration and drop identity and not only its name.
//
// A routine is addressed by its argument list as well as its name, so the drop
// identity travels with the change rather than in a list beside it.
//
// See [ColumnChanges] for why both sides carry and why the wire shape does not
// change.
type FunctionChanges []RoutineChange

// MarshalJSON writes the names alone, the shape `functions_added` and
// `functions_removed` have always had.
func (f FunctionChanges) MarshalJSON() ([]byte, error) {
	if f == nil {
		return []byte("null"), nil
	}
	return json.Marshal(f.Names())
}

// Names is the routine names this change applies to.
func (f FunctionChanges) Names() []string {
	if f == nil {
		return nil
	}
	names := make([]string, 0, len(f))
	for _, routine := range f {
		names = append(names, routine.Name)
	}
	return names
}

// Declarations is the routines this change carries, for a consumer that wants
// the declaration rather than the change around it.
func (f FunctionChanges) Declarations() []schemamodel.Function {
	if f == nil {
		return nil
	}
	declarations := make([]schemamodel.Function, 0, len(f))
	for _, routine := range f {
		declarations = append(declarations, routine.Function)
	}
	return declarations
}

// Removals describes these routines the way a planner addresses a DROP.
func (f FunctionChanges) Removals() []RoutineRemoval {
	if f == nil {
		return nil
	}
	removals := make([]RoutineRemoval, 0, len(f))
	for _, routine := range f {
		removals = append(removals, RoutineRemoval{Name: routine.Name, Signature: routine.Signature})
	}
	return removals
}

// EnumChanges is a set of enum types one change applies to, carrying each one's
// values and not only its name.
//
// catalog.Enum and schemamodel.Enum declare the same three properties -- name,
// schema and ordered values -- with nothing on either side the other cannot
// hold. See [ColumnChanges] for why both sides carry the operand and why the
// wire shape is a list of names.
type EnumChanges []schemamodel.Enum

// MarshalJSON writes the names alone, the shape `enums_added` and
// `enums_removed` have always had.
func (e EnumChanges) MarshalJSON() ([]byte, error) {
	if e == nil {
		return []byte("null"), nil
	}
	return json.Marshal(e.Names())
}

// Names is the enum names this change applies to.
func (e EnumChanges) Names() []string {
	if e == nil {
		return nil
	}
	names := make([]string, 0, len(e))
	for _, enum := range e {
		names = append(names, enum.QualifiedName())
	}
	return names
}

// SequenceChanges is a set of sequences one change applies to, carrying each
// one's definition and not only its name.
//
// See [ColumnChanges] for why both sides carry the operand and why the wire
// shape is a list of names.
type SequenceChanges []schemamodel.Sequence

// MarshalJSON writes the names alone, the shape `sequences_added` and
// `sequences_removed` have always had.
func (s SequenceChanges) MarshalJSON() ([]byte, error) {
	if s == nil {
		return []byte("null"), nil
	}
	return json.Marshal(s.Names())
}

// Names is the sequence names this change applies to.
func (s SequenceChanges) Names() []string {
	if s == nil {
		return nil
	}
	names := make([]string, 0, len(s))
	for _, sequence := range s {
		names = append(names, sequence.QualifiedName())
	}
	return names
}

// IndexRef identifies an index together with its owning table.
// Table-qualified identity is required for dialects such as MySQL and MariaDB,
// where index names are scoped to a table rather than the database.
type IndexRef struct {
	// Name is the raw, unqualified index identifier. TableName carries the
	// namespace used by schema-scoped dialects.
	Name string `json:"name"`

	// TableName is the qualified name of the table that owns the index.
	TableName string `json:"table_name"`
}

// ConstraintIdentity is what makes two constraint records one object.
//
// The three parts are already FOLDED by the target's rules, and they are kept
// apart rather than joined so that no consumer has to parse them back out. A
// zero value means the producer did not resolve one, which is not the same as a
// constraint in no schema: a consumer that keys on identity has to say which it
// is rather than treat an empty struct as a match.
//
// It exists because the two halves of one modified constraint arrive under two
// spellings -- `widget` from a description and `public.widget` from a catalog --
// and every consumer that paired them by spelling had to fold the names again
// to do it. Folding downstream applies the target's rule twice on one side of
// the pipeline and once on the other, which is how a drop came to be paired
// with a constraint the comparator never removed (stokaro/ptah#1663,
// stokaro/ptah#1987).
type ConstraintIdentity struct {
	// Schema is the folded schema the constraint's table lives in, resolved to
	// the target's default when the source left it unwritten.
	Schema string `json:"schema,omitempty"`

	// Table is the folded name of the table the constraint is on.
	Table string `json:"table,omitempty"`

	// Name is the folded constraint name, under the rule the engine resolves
	// one by -- which is the index rule, not the column rule
	// (stokaro/ptah#2028).
	Name string `json:"name,omitempty"`
}

// ConstraintIdentityFor normalizes a qualified table and a constraint name
// with the target's identifier rules. An empty name returns the zero identity.
func ConstraintIdentityFor(
	semantics identifier.Semantics,
	table, constraint string,
) ConstraintIdentity {
	if constraint == "" {
		return ConstraintIdentity{}
	}
	ref, ok := tableref.Parse(table)
	if !ok {
		ref.Name = table
	}
	id := objectidentity.NewBuilder(semantics).ConstraintParts(ref.Schema, ref.Name, constraint)
	return ConstraintIdentity{
		Schema: id.Schema.Normalized,
		Table:  id.Parent.Normalized,
		Name:   id.Name.Normalized,
	}
}

// ConstraintAdditionsFor returns all hosts of each requested constraint in
// request order. Repeated names count once. Missing names contribute nothing.
// Use [ResolveConstraintAdditions] for a missing list and target identities.
// A nil database yields no additions. Neither function changes the declaration.
func ConstraintAdditionsFor(desired *schemamodel.Database, names ...string) ConstraintAdditions {
	additions, _ := ResolveConstraintAdditions(desired, "", names...)
	return additions
}

// ResolveConstraintAdditions returns each requested name once per host and
// lists missing names once, in first-request order. It reads table constraints,
// column checks and foreign keys. A nil database leaves every name missing.
// Pass a dialect to apply its default naming and identity rules. With an empty
// dialect the planner supplies the identity.
func ResolveConstraintAdditions(desired *schemamodel.Database, dialect string, names ...string) (ConstraintAdditions, []string) {
	if len(names) == 0 {
		return nil, nil
	}
	byName := make(map[string][]ConstraintAdditionInfo)
	if desired != nil {
		model := *desired
		model.Fields = schemaprep.FieldsWithEmbeddedMaterializations(desired)
		desired = &model
		if dialect != "" {
			desired = schemaprep.AssignDefaultConstraintNames(desired, dialect)
		}
		for _, declared := range declarationsWithChecks(desired, dialect) {
			host := constraintHostTable(desired, declared)
			byName[declared.Name] = append(byName[declared.Name], ConstraintAdditionInfo{
				Name:            declared.Name,
				TableName:       host,
				Type:            declared.Type,
				Columns:         append([]string(nil), declared.Columns...),
				IncludeColumns:  append([]string(nil), declared.IncludeColumns...),
				NullsDistinct:   clonedBool(declared.NullsDistinct),
				CheckExpression: declared.CheckExpression,
				UsingMethod:     declared.UsingMethod,
				Facets:          declared.Facets,
				ForeignTable:    declared.ForeignTable,
				ForeignColumn:   declared.ForeignColumn,
				ForeignColumns:  append([]string(nil), declared.ForeignColumnsOrDefault()...),
				OnDelete:        declared.OnDelete,
				OnUpdate:        declared.OnUpdate,
				Deferrable:      declared.Deferrable,
				Initially:       declared.Initially,
				Match:           declared.Match,
				NotEnforced:     declared.NotEnforced,
				WithoutOverlaps: declared.WithoutOverlaps,
				Period:          declared.Period,
				NotValid:        declared.NotValid,
				Comment:         declared.Comment,
			})
		}
		for _, key := range ForeignKeyDeclarationsOf(desired) {
			byName[key.Name] = append(byName[key.Name], ConstraintAdditionInfo{
				Name: key.Name, TableName: key.TableName, Type: "FOREIGN KEY", Columns: key.Columns, ForeignTable: key.ForeignTable,
				ForeignColumn: key.ForeignColumn, ForeignColumns: key.ForeignColumns, OnDelete: key.OnDelete, OnUpdate: key.OnUpdate,
				Deferrable: key.Deferrable, Initially: key.Initially, Match: key.Match, NotEnforced: key.NotEnforced,
			})
		}
	}
	var additions ConstraintAdditions
	var missing []string
	seen := make(map[string]bool)
	for _, name := range names {
		if seen[name] {
			continue
		}
		seen[name] = true
		hosts := make(map[string]bool)
		for _, add := range byName[name] {
			if hosts[add.TableName] || add.TableName == "" || name == "" {
				continue
			}
			hosts[add.TableName] = true
			if dialect != "" {
				add.Identity = ConstraintIdentityFor(identifier.ForDialect(dialect), add.TableName, name)
			}
			additions = append(additions, add)
		}
		if len(hosts) == 0 {
			missing = append(missing, name)
		}
	}
	return additions, missing
}

func clonedBool(value *bool) *bool {
	if value == nil {
		return nil
	}
	return new(*value)
}

func declarationsWithChecks(desired *schemamodel.Database, dialect string) []schemamodel.Constraint {
	declared := slices.Clone(desired.Constraints)
	for _, table := range desired.Tables {
		checks := schemaprep.ColumnCheckNames(table, desired.Fields, desired.Constraints, dialect)
		for _, field := range desired.Fields {
			if field.StructName != table.StructName {
				continue
			}
			field = schemaprep.WithJSONCheck(field, dialect)
			if field.Check == "" {
				continue
			}
			declared = append(declared, schemamodel.Constraint{StructName: field.StructName, Table: table.QualifiedName(), Name: checks[field.Name], Type: "CHECK", CheckExpression: field.Check, NotEnforced: field.CheckNotEnforced})
		}
		declared = append(declared, schemaprep.TableCheckConstraints(table, desired.Fields, desired.Constraints, dialect)...)
	}
	return declared
}

func constraintHostTable(desired *schemamodel.Database, constraint schemamodel.Constraint) string {
	if constraint.Table != "" {
		return constraint.Table
	}
	for _, table := range desired.Tables {
		if table.StructName == constraint.StructName {
			return table.QualifiedName()
		}
	}
	return ""
}

// ConstraintAdditions is the set of constraints one diff creates, carrying each
// one's definition and not only its name.
type ConstraintAdditions []ConstraintAdditionInfo

// Names is the constraint names, in the order the additions are held.
//
// A name repeats when one constraint name is hosted by several tables, which an
// embedded inline-relation mixin produces (stokaro/ptah#197). That repetition is
// the fact, not a defect: each host is its own object.
func (c ConstraintAdditions) Names() []string {
	if c == nil {
		return nil
	}
	names := make([]string, 0, len(c))
	for _, addition := range c {
		names = append(names, addition.Name)
	}
	return names
}

// ConstraintRemovals is the set of constraints one diff drops, carrying each
// one's host and kind and not only its name.
type ConstraintRemovals []ConstraintRemovalInfo

// Names is the constraint names, in the order the removals are held.
func (c ConstraintRemovals) Names() []string {
	if c == nil {
		return nil
	}
	names := make([]string, 0, len(c))
	for _, removal := range c {
		names = append(names, removal.Name)
	}
	return names
}

// ConstraintRemovalInfo contains information about a constraint that needs to be
// removed, including the constraint name, the table it belongs to, and its type.
//
// This is needed for databases like MySQL/MariaDB that require both the table
// name and a type-specific drop syntax — e.g. FOREIGN KEY constraints are
// dropped with `ALTER TABLE <table> DROP FOREIGN KEY <name>` rather than
// `DROP CONSTRAINT`. The plain ConstraintsRemoved name list discards the table
// name, which the comparator does know at diff time, so it is preserved here in
// parallel.
type ConstraintRemovalInfo struct {
	// Name is the name of the constraint to be removed
	Name string `json:"name"`

	// TableName is the name of the table that the constraint belongs to
	TableName string `json:"table_name"`

	// Type is the constraint type (FOREIGN KEY, CHECK, UNIQUE, PRIMARY KEY, ...)
	Type string `json:"type"`

	// Columns are the constraint's columns in constraint order, where the
	// comparison read them from the database or the reversal from the forward
	// addition. It is empty where neither knows them. A planner reads it to
	// order a key's drop before an addition over the same columns.
	Columns []string `json:"columns,omitempty"`

	// Identity is what pairs this removal with an addition of the same object.
	// Name and TableName stay because they are the spellings a statement and a
	// diagnostic are written with; this is the comparison form.
	Identity ConstraintIdentity `json:"identity,omitzero"`

	// GeneratedName reports that the server chose Name because the
	// constraint's declaration gave none; see
	// [ptah.run/catalog.Constraint.GeneratedName]. Another database holding
	// the same constraint has another name for it, so a planner hands the
	// renderer the definition to find it by.
	GeneratedName bool `json:"generated_name,omitempty"`

	// CheckExpression is the condition of a CHECK constraint whose name the
	// server chose, as the database holds it: what finds the constraint where
	// its name differs. It is empty for every other constraint.
	CheckExpression string `json:"check_expression,omitempty"`

	// ForeignTable is the table a foreign key whose name the server chose
	// references, qualified as the database holds it. With Columns it is what
	// finds the key where its name differs, since a table may hold a key on
	// the same columns for each of two tables. It is empty for every other
	// constraint.
	ForeignTable string `json:"foreign_table,omitempty"`

	// Deferrable and Initially are the deferral of that CHECK, as the
	// database holds it, with Initially "deferred" or "immediate". A
	// replacement that changes only the deferral holds the same condition and
	// is added before the old CHECK is dropped, so the condition alone finds
	// both. They are set only where CheckExpression is.
	Deferrable bool   `json:"deferrable,omitempty"`
	Initially  string `json:"initially,omitempty"`

	// TwinState reports that the table holds another constraint whose name
	// the server chose with the same definition, so the definition alone
	// finds two. Disabled and NotValid then say which of them this one is,
	// as the database holds it. All three are unset otherwise, so the removal
	// finds its constraint by definition whatever state it is in where the
	// migration runs.
	TwinState bool `json:"twin_state,omitempty"`
	Disabled  bool `json:"disabled,omitempty"`
	NotValid  bool `json:"not_valid,omitempty"`

	// Twins is how many other constraints of the table a removal that finds
	// this one by its definition finds as well: constraints whose name the
	// server chose, of this kind and definition, and in this one's state
	// under TwinState. TwinsKept is how many of them the plan keeps, the rest
	// being removals of their own. Twins cannot be told apart, so a renderer
	// that finds the constraint by its definition may drop any one of them,
	// and drops nothing where it finds TwinsKept or fewer, or more than
	// Twins + 1: the database is then not the one the plan was made from.
	// Both are zero where the definition finds this constraint alone.
	Twins     int `json:"twins,omitempty"`
	TwinsKept int `json:"twins_kept,omitempty"`
}

// ForeignKeyRemovalInfo supplies the local and referenced columns needed to
// order a foreign-key removal around column changes. It is supplemental to a
// matching ConstraintRemovalInfo, correlated by table and constraint name; it
// does not independently describe a schema change and is ignored without that
// base removal. The separate collection keeps ConstraintRemovalInfo a
// comparable three-field identity value.
type ForeignKeyRemovalInfo struct {
	// Name is the foreign-key constraint name.
	Name string `json:"name"`
	// TableName is the local table that owns the foreign key.
	TableName string `json:"table_name"`
	// Columns are the local columns in constraint order.
	Columns []string `json:"columns,omitempty"`
	// ForeignTable is the referenced table.
	ForeignTable string `json:"foreign_table"`
	// ForeignColumns are the referenced columns in constraint order.
	ForeignColumns []string `json:"foreign_columns,omitempty"`
	// Identity is the constraint's, and it is the same value the matching
	// ConstraintRemovalInfo carries: this record is supplemental to that one and
	// is correlated with it. Correlating by the two spellings instead is what
	// makes a foreign key on `widget` fail to find its detail recorded under
	// `public.widget`.
	Identity ConstraintIdentity `json:"identity,omitzero"`
}

// ConstraintAdditionInfo contains the table-qualified definition of a
// constraint that needs to be added, in parallel to the bare ConstraintsAdded
// name list (mirroring ConstraintsRemoved).
//
// This exists because a field-level FOREIGN KEY whose constraint name repeats
// across several tables cannot be resolved from the name alone. The canonical
// case is an embedded inline-relation mixin: a shared base struct that carries
// `foreign=` fields (e.g. tenant_id with foreign_key_name="fk_entity_tenant")
// and is embedded into many concrete tables, so the same FK name legitimately
// lands on every host table. The mixin's Go struct name is not a table, so a
// planner that re-derives the table from the field's StructName emits
// `ALTER TABLE <MixinStruct> ...` once per host, all collapsed onto the bogus
// name (issue #197). Carrying the concrete table (and the full FK definition)
// here lets the planner emit one correct ALTER TABLE per real host table.
type ConstraintAdditionInfo struct {
	// Facets carries the settings feature owners keep on the constraint
	// into its creation, such as the MySQL family's block-size hint of a
	// primary key. A planner writes the ones the target's owner renders and
	// refuses the others.
	Facets schemaext.Facets `json:"facets,omitzero"`
	// Name is the name of the constraint to be added.
	Name string `json:"name"`

	// GeneratedName reports that the server chose Name for the constraint this
	// addition restores, because its declaration gave none, as a down
	// migration restores a constraint the up migration dropped. A planner adds
	// the constraint without the name, so the server chooses one again: the
	// name belongs to the database it was read from, and another database may
	// already use it.
	GeneratedName bool `json:"generated_name,omitempty"`

	// TableName is the concrete database table the constraint is added to.
	TableName string `json:"table_name"`

	// Type is the constraint type (FOREIGN KEY, CHECK, UNIQUE, ...).
	Type string `json:"type"`

	// Columns are the local columns the constraint covers (UNIQUE columns or FK
	// source columns).
	Columns []string `json:"columns,omitempty"`
	// IncludeColumns carries PostgreSQL INCLUDE columns for covering UNIQUE and
	// PRIMARY KEY constraints.
	IncludeColumns []string `json:"include_columns,omitempty"`
	// NullsDistinct carries PostgreSQL UNIQUE NULLS [NOT] DISTINCT state.
	// Nil means the clause was not specified.
	NullsDistinct *bool `json:"nulls_distinct,omitempty"`
	// Deferrable and Initially carry a foreign key's deferral to the planner.
	//
	// Without them a difference the comparator detected arrived with the
	// property already gone, so the ALTER that was supposed to apply a declared
	// DEFERRABLE built a plain key instead -- and where the change is expressed
	// as a drop and an add, the add REMOVED a deferral the database had
	// (stokaro/ptah#2216).
	Deferrable bool   `json:"deferrable,omitempty"`
	Initially  string `json:"initially,omitempty"`
	// Match and NotEnforced carry a foreign key's MATCH type and a CHECK's or
	// foreign key's `NOT ENFORCED` to the planner, for the same reason: an
	// addition built without them writes a key that checks what the
	// declaration said it does not (stokaro/ptah#3853).
	Match       string `json:"match,omitempty"`
	NotEnforced bool   `json:"not_enforced,omitempty"`
	// WithoutOverlaps and Period carry a temporal key to the planner: a PRIMARY
	// KEY or UNIQUE whose last column is kept from overlapping, and a foreign
	// key whose last columns are compared as periods. An addition built
	// without them writes a key that accepts the rows the declaration forbids
	// (stokaro/ptah#6330).
	WithoutOverlaps bool `json:"without_overlaps,omitempty"`
	Period          bool `json:"period,omitempty"`
	// NotValid asks for the constraint to be added without checking the rows
	// the table holds, as the declaration allows; see
	// [ptah.run/core/schemamodel.Constraint.NotValid].
	NotValid bool `json:"not_valid,omitempty"`
	// Comment is the constraint's description, carried for the same reason
	// Deferrable is: a fact the comparator saw on the desired constraint has to
	// reach the statement that creates it, or the ALTER builds a constraint the
	// author described and the database holds one nobody did
	// (stokaro/ptah#2611, the shape of #2216).
	//
	// A comment change on an existing constraint is carried separately in
	// [SchemaDiff.ConstraintCommentsChanged].
	Comment string `json:"comment,omitempty"`
	// CheckExpression is the CHECK predicate body (CHECK only).
	CheckExpression string `json:"check_expression,omitempty"`

	// UsingMethod is the index access method of a PRIMARY KEY.
	UsingMethod string `json:"using_method,omitempty"`

	// RenamedFrom names the live primary key this addition is, under another
	// name: same columns and same definition. It names the live CHECK the
	// server named that a CHECK under a written name is, on a dialect that
	// renames a CHECK in place. The removal of that constraint stays in the
	// diff beside the addition, and a planner writes the two as a rename.
	RenamedFrom string `json:"renamed_from,omitempty"`

	// Replaces names the indexes this UNIQUE or PRIMARY KEY addition takes over
	// from on its table, as [IndexChange.Replaces] does for an index: a key is an
	// index on a server that fills this, and the server drops an index it built for
	// a foreign key once the key is in. It rides off the wire, like the index's.
	Replaces []IndexRef `json:"-"`

	// ForeignTable / ForeignColumn / ForeignColumns describe the FK target
	// (FOREIGN KEY only). ForeignColumn is kept for compatibility with older
	// single-column callers; ForeignColumns carries the full referenced column
	// list for composite keys.
	ForeignTable   string   `json:"foreign_table,omitempty"`
	ForeignColumn  string   `json:"foreign_column,omitempty"`
	ForeignColumns []string `json:"foreign_columns,omitempty"`

	// OnDelete / OnUpdate are the referential actions (FOREIGN KEY only).
	OnDelete string `json:"on_delete,omitempty"`
	OnUpdate string `json:"on_update,omitempty"`

	// Identity is what pairs this addition with a removal of the same object.
	// Name and TableName stay because they are the spellings a statement and a
	// diagnostic are written with; this is the comparison form.
	Identity ConstraintIdentity `json:"identity,omitzero"`
}

// RoutineRemoval is one routine to drop, named the way a server can address it.
//
// The signature is not decoration: a routine name is not unique in a schema that
// overloads, and the DROP statement has to say which one. It is the catalog's
// own argument list where the reader fills one, and the declared parameters
// otherwise (stokaro/ptah#2296).
type RoutineRemoval struct {
	// Name is the qualified routine name.
	Name string `json:"name"`
	// Signature is the argument list, nil when no producer established one.
	// An empty list is not the same answer: it addresses the routine of this
	// name that takes no arguments, which a schema holding overloads needs to
	// say. See [ptah.run/catalog.Function.DropIdentity].
	Signature *string `json:"signature,omitempty"`
}

// OwnerPrivilegeDeviation is a declared object whose owner revoked from itself
// privileges the object type gives its owner by default, which the desired
// state does not manage. It is what [SchemaDiff.UnmanagedOwnerPrivileges]
// lists.
type OwnerPrivilegeDeviation struct {
	// ObjectType is the grant object type, such as TABLE or SEQUENCE. A
	// view's privileges are a table's.
	ObjectType string
	// Object is the object's name as the database reads it, schema-qualified
	// where the read qualifies it.
	Object string
	// Owner is the role that owns the object.
	Owner string
	// Missing are the privileges the owner revoked from itself, sorted.
	Missing []string
}

// Note is the line a report writes for the deviation.
func (d OwnerPrivilegeDeviation) Note() string {
	return fmt.Sprintf("%s %s: owner %s lacks %s, which PostgreSQL gives an owner by default; the schema does not manage them, so nothing is planned",
		strings.ToLower(d.ObjectType), d.Object, d.Owner, strings.Join(d.Missing, ", "))
}

// UndecidedExpression names one object of [SchemaDiff.UndecidedExpressions].
type UndecidedExpression struct {
	// Index reports an index. The object is a generated column otherwise.
	Index bool
	// Name is the object as a report names it: `items.total` for a column, and
	// `IX_TOTAL on ITEMS` for an index.
	Name string
}

// String is the object with its kind, such as "generated column items.total".
func (e UndecidedExpression) String() string {
	if e.Index {
		return "index " + e.Name
	}
	return "generated column " + e.Name
}

// SchemaDiff represents comprehensive differences between two database schemas.
//
// This structure captures all types of schema changes that can occur between a target
// schema (generated from Go struct annotations) and an existing database schema.
// It provides a complete picture of what needs to be modified to bring the database
// schema in line with the application's expected schema.
//
// # Structure Organization
//
// The diff is organized by database object type for clear categorization:
//   - Tables: New, removed, and modified table structures
//   - Enums: New, removed, and modified enum types
//   - Indexes: New and removed database indexes
//
// # JSON Serialization
//
// All fields are JSON-serializable for integration with external tools,
// CI/CD pipelines, and migration management systems.
//
// # Example Usage
//
//	diff := &difftypes.SchemaDiff{
//		TablesAdded: difftypes.TableCreationsFor(desired, "users", "posts"),
//		EnumsAdded:  difftypes.EnumChanges(desired.Enums),
//	}
//
//	if diff.HasChanges() {
//		fmt.Printf("Found %d new tables\n", len(diff.TablesAdded))
//	}
//
// The list fields carry whole definitions rather than names, read out of the
// desired schema by the constructor family: [TableCreationsFor],
// [IndexAdditionsFor] and [ConstraintAdditionsFor].
type SchemaDiff struct {
	// FullText records SQL Server full-text catalog and index changes.
	FullText *FullTextChanges `json:"fulltext,omitempty"`
	// DefinedTypes describes the alias and table types that change.
	DefinedTypes []DefinedTypeChange `json:"defined_types,omitempty"`
	// Dictionaries carries the old and new definitions in migration order.
	Dictionaries []DictionaryChange `json:"dictionaries,omitempty"`
	// Renames are explicit changes of identity that preserve rows. Comparators
	// report the other changes under the destination identities.
	Renames []DeclaredRename `json:"renames,omitempty"`

	// RenamesAfterChanges places the inverse renames after the rollback's
	// other changes, which still address the forward destination identities.
	RenamesAfterChanges bool `json:"renames_after_changes,omitempty"`

	// TablePreparation retains the source and prepared comparison inputs.
	// It is provenance, not intent: a prepared table is the planning parent of a
	// change, never a change. The reverse plan of a migration reads its own
	// copy, prepared from the tables the forward plan leaves.
	// Report JSON omits these captures; it is not a durable plan codec.
	TablePreparation *schemapreparation.Capture `json:"-"`

	// FeatureChanges holds changes to standalone feature objects. Table-owned
	// changes stay with their table, except a change to an object the current
	// side holds below a table it does not hold, of a kind whose registration
	// says the target keeps it when the table is dropped (see
	// [ptah.run/engine.ObjectComparison.OutlivesParent]): it is planned here,
	// and a [TableCreation] of that table leaves the object out of
	// [TableCreation.OwnedObjects].
	FeatureChanges []schemaext.ChangeRecord `json:"feature_changes,omitzero"`
	// SkippedFeatures are the objects the comparison left out because the
	// target does not serve their model and their owner answers
	// [schemaext.OffTargetSkip]. They are not changes: a plan writes one
	// comment line for each, a report writes the same line beside its
	// result, and [SchemaDiff.HasChanges] does not count them. Like the
	// planner inputs below it is not on the wire.
	SkippedFeatures []schemaext.SkippedObject `json:"-"`
	// UnmanagedOwnerPrivileges are the declared objects whose owner holds
	// less than the object type gives its owner by default, in privileges the
	// desired state neither grants nor revokes. They are diagnostics, not
	// changes: Ptah plans no GRANT for a privilege the desired state does not
	// manage, a report writes one line for each beside its result, and
	// [SchemaDiff.HasChanges] does not count them. Like SkippedFeatures it is
	// not on the wire.
	UnmanagedOwnerPrivileges []OwnerPrivilegeDeviation `json:"-"`
	// UnmanagedFeatures are the feature objects the database holds that the
	// desired state does not manage, such as the objects of a model the
	// schema declares nothing of. They are diagnostics, not changes: Ptah
	// plans nothing for them, a report writes one line for each beside its
	// result, and [SchemaDiff.HasChanges] does not count them. Like
	// SkippedFeatures it is not on the wire.
	UnmanagedFeatures []schemaext.UnmanagedObject `json:"-"`
	// UnvalidatedTarget names the target of a comparison that took the
	// desired state without the engine's check of the declaration as a whole,
	// because the engine offers no schema validation service. It is empty
	// when the check ran. Such an engine has checked each declared value
	// against its model, and refuses an object it cannot hold only when the
	// plan runs. It is a diagnostic, not a change: a report writes one line
	// beside its result. Like UnmanagedFeatures it is not on the wire.
	UnvalidatedTarget string `json:"-"`
	// UndecidedExpressions names, in order, the generated columns and the
	// indexes whose expression the comparison could not decide: the target
	// stores its own spelling of an expression, as Oracle does, and no server
	// said how it spells the declared one. Each may hold another expression
	// than the declaration states. They are diagnostics, not changes: Ptah
	// plans nothing for them, and a report names them beside its result. Like
	// UnmanagedFeatures it is not on the wire.
	UndecidedExpressions []UndecidedExpression `json:"-"`
	// IdentifierSemantics records live catalog identifier rules used to produce
	// this diff. It is absent for dialect-only comparisons, whose planners use
	// conservative offline defaults.
	IdentifierSemantics *identifier.Semantics `json:"identifier_semantics,omitempty"`
	// NameFolding is how the server the comparison read compares database and
	// table names, on a dialect whose servers each compare them by a setting
	// ([ptah.run/core/platform.NamesFoldBySetting]): MySQL and MariaDB, under
	// lower_case_table_names. The database-aware comparison entry points of
	// [ptah.run/migration/schemadiff] set it from
	// [ptah.run/catalog.ServerInfo.NameFolding]. Every other diff leaves it
	// [catalog.NameFoldingUnknown].
	//
	// A planner reads it before it plans a database the diff creates beside one
	// it drops whose name differs only in case. Only [catalog.NameFoldingExact]
	// says that the two are two databases. On a server that folds names they
	// are one: `CREATE SCHEMA IF NOT EXISTS` creates nothing, and the `DROP
	// DATABASE` after it removes the database with every table in it. Like
	// ConnectedAccount it is not on the wire.
	NameFolding catalog.NameFolding `json:"-"`

	// SchemasAdded are the schemas a comparison creates, whether or not anything
	// is in them. On MySQL and MariaDB, a whole-server comparison adds the
	// databases the desired state declares, or puts a table or a sequence in, and
	// the server does not hold, each with the character set and collation the
	// declaration gives it; a comparison scoped to one database never does. On an
	// engine whose schemas are namespaces, a comparison adds the schemas the
	// desired state declares and the read does not hold. A schema an object only
	// names is not one of them: its creation comes with the object.
	SchemasAdded []schemamodel.Schema `json:"schemas_added,omitempty"`

	// SchemasRemoved are the schemas, by name, that a plan drops. On MySQL and
	// MariaDB, a whole-server comparison removes the user databases the server
	// holds and the desired state neither declares nor puts a table or a sequence
	// in, and dropping one drops every object in it. No other comparison fills
	// it: there it comes only from reversing [SchemaDiff.SchemasAdded], and the
	// drop fails on a schema that holds anything.
	SchemasRemoved []string `json:"schemas_removed,omitempty"`

	// RemovalsBlocked are the drops a comparison found and did not plan,
	// because the database or table holds an object a selection left out of
	// the description, and dropping it would remove that object too: with
	// --exclude db.t, the database db, and with --exclude db.u.c, the table
	// db.u. A table so blocked stays as the database holds it, so what it
	// needs stays too, and is listed with a [BlockedRemoval.NeededBy]: a
	// table its foreign key references, a function its trigger executes, or
	// an enum type a column of it has. A command that plans or applies SQL
	// refuses a comparison that holds one; a command that reports lists it
	// with its other findings. Sorted with the drops the selection blocks
	// first, then by kind, then name.
	RemovalsBlocked []BlockedRemoval `json:"removals_blocked,omitempty"`

	// RemovedTableNeeds and RemovedColumnNeeds name the objects a drop
	// policy must keep if it retains those tables or columns. Only the
	// comparison has the catalog and its recorded dependencies.
	RemovedTableNeeds  []catalog.DependencyObject `json:"-"`
	RemovedColumnNeeds []catalog.DependencyObject `json:"-"`

	// SchemasModified are the schemas both sides hold whose character set or
	// collation the desired state declares differently, on a whole-server
	// comparison of MySQL or MariaDB.
	SchemasModified []SchemaChange `json:"schemas_modified,omitempty"`

	// TablesAdded is the tables that exist in the target schema and not in
	// the current database, each carried as the [TableCreation] CREATE TABLE
	// renders from. Names gives the table spellings, and the JSON stays the
	// array of names used by a diff report.
	TablesAdded TableChanges `json:"tables_added"`

	// TablesRemoved captures tables that exist only in the current database,
	// including the child state that a drop would destroy.
	TablesRemoved TableRemovals `json:"tables_removed"`

	// TablesModified contains detailed information about tables that exist in both
	// schemas but have structural differences (columns, constraints, etc.)
	TablesModified []TableDiff `json:"tables_modified"`

	// EnumsAdded is the enum types that exist in the target schema and not in
	// the current database, each carrying its values; see [EnumChanges].
	EnumsAdded EnumChanges `json:"enums_added"`

	// EnumsRemoved is the enum types that exist in the current database and
	// not in the target schema (potentially dangerous - may break existing
	// data), each carrying its values; see [EnumChanges].
	EnumsRemoved EnumChanges `json:"enums_removed"`

	// EnumsModified contains detailed information about enum types that exist in both
	// schemas but have different values (additions/removals)
	EnumsModified []EnumDiff `json:"enums_modified"`

	// IndexesAdded contains table-qualified indexes that exist in the target
	// schema but not in the current database schema.
	IndexesAdded IndexChanges `json:"indexes_added"`

	// IndexesRemoved contains table-qualified indexes that exist in the current
	// database but not in the target schema. Removing them may affect query
	// plans or uniqueness protections.
	IndexesRemoved []IndexRef `json:"indexes_removed"`

	// ConstraintBackedIndexRemovals is the subset of IndexesRemoved whose
	// object is enforced by a UNIQUE constraint of the same name on the same
	// table. It records what the object is; each planner spells the statement
	// its engine accepts.
	//
	// PostgreSQL refuses the index spelling for one:
	// `cannot drop index uq_users_email because constraint uq_users_email on
	// table users requires it (SQLSTATE 2BP01)`, measured on 17.10, so its
	// planner drops the constraint instead. MySQL and MariaDB are the opposite
	// case -- a unique key and its index are one catalog row that `DROP INDEX`
	// drops, which is what the pinned community binary plans there -- so
	// their planners ignore the list and their plans are unchanged by it.
	//
	// The list is not PostgreSQL-only, because the down direction needs it on
	// every engine: what was dropped was a UNIQUE constraint, and a rollback
	// that reverses it into an index addition restores the wrong object (see
	// the generator's reverseIndexRemovals).
	//
	// It supplements IndexesRemoved rather than adding to it: every entry here
	// is one of those removals, spelled as the constraint drop the engine
	// needs. See [SupplementLists] for what that means to a reader.
	ConstraintBackedIndexRemovals []IndexRef `json:"constraint_backed_index_removals,omitempty" ptah:"supplement=indexes_removed"`

	// IndexVisibilityChanged holds the indexes both sides hold with the same
	// definition whose visibility to the optimizer differs, each with the
	// visibility the declaration asks for. A plan changes it in place: MySQL's
	// `ALTER INDEX k VISIBLE | INVISIBLE`, MariaDB's `[NOT] IGNORED`. An index
	// this diff adds, or drops and adds again, carries its visibility in the
	// addition and is not here.
	IndexVisibilityChanged []IndexVisibilityChange `json:"index_visibility_changed"`

	// IndexesRenamed holds the indexes a plan renames in place: an index the
	// database holds and the declaration does not, paired with one the
	// declaration holds and the database does not, on the same table and with
	// the same definition. An index in this list is in neither IndexesAdded
	// nor IndexesRemoved.
	//
	// The comparison pairs them only on a target with
	// [ptah.run/core/platform/capability.IndexRename], which is YDB's: there
	// the rename keeps the index and its partitioning where a drop and a
	// create would rebuild it. Every other target gets the removal and the
	// addition.
	IndexesRenamed []IndexRename `json:"indexes_renamed,omitempty"`

	// IndexCommentsChanged holds the index comments a plan writes in place,
	// on a target that keeps an index's comment apart from its definition.
	//
	// On a target with
	// [ptah.run/core/platform/capability.CommentAttributes], which is YDB's,
	// the comment is an attribute of the index's table, keyed by the index's
	// name. An entry names an index whose comment differs between the two
	// sides; a renamed index whose comment moves to its new name; and a
	// dropped index whose comment its table keeps until a plan removes it.
	// An index this diff adds writes its own comment with the addition, so
	// one dropped and added again is here only where the addition cannot
	// remove the comment the old index left.
	//
	// On a target with [ptah.run/core/platform/capability.IndexComments], the
	// PostgreSQL family's, the comment belongs to the index and goes with it:
	// an entry names an index both sides hold and the plan keeps, whose
	// comment differs. COMMENT ON INDEX changes it in place.
	IndexCommentsChanged []IndexCommentChange `json:"index_comments_changed,omitempty"`

	// FunctionsAdded is the routines that exist in the target schema and not
	// in the current database, each carrying its declaration and drop
	// identity; see [FunctionChanges].
	FunctionsAdded FunctionChanges `json:"functions_added"`

	// FunctionsRemoved is the functions that exist in the current database and
	// not in the target schema (potentially dangerous - may break existing
	// functionality), each carrying its declaration and drop identity; see
	// [FunctionChanges]. A removed procedure is reported in ProceduresRemoved
	// instead.
	FunctionsRemoved FunctionChanges `json:"functions_removed"`
	// ProceduresRemoved names the procedures the database holds and the desired
	// state does not.
	//
	// It is separate from FunctionsRemoved because the DROP verb has to match the
	// object: a server answers `DROP FUNCTION` aimed at a procedure by name, and
	// the removal is the one operation whose kind cannot be recovered from the
	// declaration -- there is no declaration left. Additions and modifications
	// stay in the function collections, where the planner reads the kind off the
	// declaration it is building from (stokaro/ptah#1722).
	ProceduresRemoved FunctionChanges `json:"procedures_removed,omitempty"`

	// FunctionsModified contains detailed information about functions that exist in both
	// schemas but have different definitions (parameters, body, attributes, etc.)
	FunctionsModified []FunctionDiff `json:"functions_modified"`

	// SequencesAdded is the standalone sequences that exist in the target
	// schema and not in the current database, each carrying its definition;
	// see [SequenceChanges].
	SequencesAdded SequenceChanges `json:"sequences_added"`

	// SequencesRemoved is the standalone sequences that exist in the current
	// database and not in the target schema (potentially dangerous - may break
	// defaults), each carrying its definition; see [SequenceChanges].
	SequencesRemoved SequenceChanges `json:"sequences_removed"`

	// SequencesModified contains detailed information about sequences that exist in both
	// schemas but have different options (increment, cache, cycle, ownership, etc.).
	SequencesModified []SequenceDiff `json:"sequences_modified"`

	// ViewsAdded is the views that exist in the target schema and not in the
	// current database, each carrying its body; see [ViewChanges].
	ViewsAdded ViewChanges `json:"views_added"`

	// ViewsRemoved is the views that exist in the current database and not in
	// the target schema, each carrying its body; see [ViewChanges].
	ViewsRemoved ViewChanges `json:"views_removed"`

	// ViewsModified contains detailed information about views with changed definitions.
	ViewsModified []ViewDiff `json:"views_modified"`

	// MaterializedViewsAdded is the materialized views that exist in the
	// target schema and not in the current database, each carrying its body;
	// see [MaterializedViewChanges].
	MaterializedViewsAdded MaterializedViewChanges `json:"materialized_views_added"`

	// MaterializedViewsRemoved is the materialized views that exist in the
	// current database and not in the target schema, each carrying its body;
	// see [MaterializedViewChanges].
	MaterializedViewsRemoved MaterializedViewChanges `json:"materialized_views_removed"`

	// MaterializedViewsModified contains detailed information about changed materialized views.
	MaterializedViewsModified []MaterializedViewDiff `json:"materialized_views_modified"`

	// TriggersAdded contains table-qualified trigger refs that exist in the target schema
	// but not in the current database schema.
	TriggersAdded []TriggerRef `json:"triggers_added"`

	// TriggersRemoved contains table-qualified trigger refs that exist in the current database
	// but not in the target schema.
	TriggersRemoved []TriggerRef `json:"triggers_removed"`

	// TriggersModified contains detailed information about changed triggers.
	TriggersModified []TriggerDiff `json:"triggers_modified"`

	// RLSPoliciesAdded contains RLS policies that exist in the target schema
	// but not in the current database schema.
	//
	// A policy name is scoped to its table, not to the schema, so the name on
	// its own does not identify a policy: two tables may each carry one called
	// "tenant_isolation". The table travels with the name for the same reason
	// it does in TriggersAdded.
	RLSPoliciesAdded []RLSPolicyRef `json:"rls_policies_added"`

	// RLSPoliciesRemoved contains RLS policies that exist in the current database
	// but not in the target schema (may remove an access-control protection)
	RLSPoliciesRemoved []RLSPolicyRef `json:"rls_policies_removed"`

	// RLSPoliciesModified contains detailed information about RLS policies that exist in both
	// schemas but have different definitions (expressions, roles, etc.)
	RLSPoliciesModified []RLSPolicyDiff `json:"rls_policies_modified"`

	// ObjectCommentsChanged holds the comment transitions of views,
	// materialized views, sequences, enum types, extensions, functions,
	// procedures, triggers, policies, schemas and roles whose comment is all
	// that differs, or whose comment differs beside a change the lists above
	// carry.
	//
	// It is a list of its own rather than a field on each kind's diff because
	// a comment is the one change these objects take in place: an object whose
	// only difference is its comment must not be dropped and created again. A
	// comparison records a transition only where the target stores the comment
	// and reads it back, so a planner never meets one it cannot apply
	// (stokaro/ptah#3627).
	ObjectCommentsChanged []ObjectCommentChange `json:"object_comments_changed"`

	// RLSPolicyIdentityConflicts records declared policies that collapse onto
	// one identity, which the lists above cannot show: a colliding pair is
	// already one entry by the time they exist.
	//
	// A planner refuses a diff that carries any, because the alternative is
	// applying one of two policies nobody chose between. It stays off the wire:
	// a refusal is not a plan, so there is nothing for a reader of a stored one
	// to do with it (stokaro/ptah#2440).
	RLSPolicyIdentityConflicts []RLSPolicyConflict `json:"-"`

	// DeclaredUserTypes is the type vocabulary a column may name, carried once
	// for the whole diff. A planner resolves a created table's column types
	// through it; see [UserTypeVocabulary] for why it is not per entry.
	DeclaredUserTypes UserTypeVocabulary `json:"-"`

	// DeclaredTables is every table the declaration holds, carried once for the
	// whole diff and off the wire.
	//
	// A foreign key names the table it references, and that table is usually
	// one this diff does NOT touch -- an existing parent a new child points at.
	// Resolving `parents` to `app.parents` therefore needs the declared table
	// list rather than anything a per-entry operand could carry, for the reason
	// [UserTypeVocabulary] gives about types (stokaro/ptah#2315).
	//
	// It holds the tables, not their columns: what a reference resolution reads
	// is the name and the schema.
	DeclaredTables []schemamodel.Table `json:"-"`

	// DeclaredSchemas is every schema the declaration holds, carried once for
	// the whole diff and off the wire.
	//
	// A plan derives the schemas it creates from the qualified names of the
	// objects it is creating, so the name arrives through a table's qualifier
	// and everything else the schema declaration carries -- its comment, its
	// character set, its collation -- has no other route to the planner
	// (stokaro/ptah#2618).
	//
	// It is read by [ptah.run/internal/planner/schemaprecondition.Node],
	// which is the one place that turns a needed schema name into a creation.
	DeclaredSchemas []schemamodel.Schema `json:"-"`
	// HeldSchemas names the schemas the database holds when the plan runs: what
	// the read found and, for a rollback, what the forward plan leaves of it. A
	// plan in the exact statement style creates no schema named here: an added
	// object in it needs no precondition, and a creation would read as a new
	// schema. It is empty for a comparison with no read, which says nothing about
	// a schema.
	HeldSchemas []string `json:"-"`

	// DeclaredViewLikes is every view and materialized view the declaration
	// holds, carried once for the whole diff and off the wire.
	//
	// A DROP that cascades reaches a view by what the view SELECTS from, and
	// that view is usually one this diff does not touch: it is not being
	// added, removed or modified, it is collateral. So the set a planner has
	// to walk is every declared view, which no per-entry operand can supply --
	// the same shape [DeclaredTables] has for a foreign key's target
	// (stokaro/ptah#2315).
	//
	// A recreate renders the view back, so this holds the whole declaration
	// of each rather than its name.
	DeclaredViewLikes ViewLikeVocabulary `json:"-"`

	// DeclaredForeignKeys is every foreign key the schema this plan runs
	// against holds, carried once for the whole diff and off the wire.
	//
	// A column whose type changes takes its foreign keys with it on the
	// MySQL family: the key is dropped before the MODIFY and put back after,
	// because MODIFY COLUMN on a referencing column is refused while the key
	// stands. Those keys are almost never in the diff -- the key itself is
	// unchanged, the column under it is not -- so no per-entry operand can
	// supply them, which is the shape [DeclaredTables] has for a reference's
	// target (stokaro/ptah#2315).
	//
	// It is the schema the plan runs against rather than the desired one, and
	// the two differ by direction: a reversal drops and restores what the
	// PRE-CHANGE database held. The comparison fills it from the declaration
	// and the reversal from the prior schema, exactly as [DeclaredTables] is
	// filled.
	DeclaredForeignKeys []ForeignKeyDeclaration `json:"-"`

	// DeclaredConstraintHosts is the whole declaration of every table a
	// constraint change names, carried once for the whole diff and off the
	// wire.
	//
	// A target that cannot ALTER a constraint into place rebuilds the table
	// around it, and a rebuild renders the table entire -- columns, indexes
	// and triggers included. Such a table has no entry in [SchemaDiff.TablesModified]
	// at all when the constraint is its only change, so no per-table operand
	// carries it and the planner assembled it from the declaration
	// (stokaro/ptah#2315).
	//
	// It is filled from the schema the plan runs against, the way
	// [DeclaredTables] is: the comparison from the declaration and the
	// reversal from the pre-change schema, because a rollback rebuilds the
	// table that database had.
	DeclaredConstraintHosts []schemacapture.TableDeclaration `json:"-"`

	// ObservedConstraintHosts captures the other operand for constraint-only
	// table rebuilds. An absent capture never implies an empty feature namespace.
	ObservedConstraintHosts []schemacapture.TableObservation `json:"-"`

	// DeclaredTableDependencies is the table dependency graph of the schema
	// this plan runs against, keyed by qualified table name and carried once
	// for the whole diff and off the wire.
	//
	// Dropping tables is the mirror of creating them: a child goes before the
	// parent it references, or the DROP is refused. A creation carries its own
	// edges in [TableCreation.DependsOn], but a removal is a name -- DROP TABLE
	// needs nothing else -- so the edges between removals have nowhere per-entry
	// to live (stokaro/ptah#2315).
	//
	// It is the schema the plan runs against, so a reversal carries the
	// pre-change database's graph. A table the graph does not name orders as it
	// arrived, which is what leaves a rollback's own ordering standing.
	DeclaredTableDependencies map[string][]string `json:"-"`

	// DeclaredFunctions is the ordering input for creating functions, carried
	// once for the whole diff and off the wire.
	//
	// A function body may call another function, so a CREATE has to come after
	// what it calls. The bodies travel with the additions, but the additions
	// are SORTED by name -- the edges between them, and the order the author
	// wrote them in, are properties of the document rather than of any one
	// entry (stokaro/ptah#2315).
	//
	// It is the schema the plan runs against, so a reversal carries the
	// pre-change database's.
	DeclaredFunctions FunctionOrdering `json:"-"`

	// DeclaredIndexes is every index the declaration holds, with the relation
	// it belongs to resolved, carried once for the whole diff and off the
	// wire.
	//
	// A planner that drops a materialized view and creates it again, to change
	// it or a column under it, takes the view's indexes with it, and those
	// indexes are usually ones this diff does not touch. This is how the
	// planner puts them back.
	//
	// It is the schema the plan runs against, so a reversal carries the
	// pre-change database's.
	DeclaredIndexes IndexChanges `json:"-"`

	// DeclaredTriggers is every trigger the declaration holds, carried once
	// for the whole diff and off the wire, for a planner that drops a view
	// and creates it again: the drop takes the view's INSTEAD OF triggers.
	//
	// It is the schema the plan runs against, so a reversal carries the
	// pre-change database's.
	DeclaredTriggers []schemamodel.Trigger `json:"-"`

	// RoutinesKept is every declared routine the database holds as declared,
	// with the argument list a DROP addresses it by, carried off the wire.
	//
	// A comparison plans only the routines that differ. A planner that drops
	// a view and creates it again also has to drop a routine whose
	// parameters or result name the view's row type, and create it again
	// after the view, and that routine is usually one this diff does not
	// touch.
	//
	// An unchanged routine is the same in both directions, so a reversal
	// carries the same list.
	RoutinesKept FunctionChanges `json:"-"`

	// CurrentNotDescribed is what the read of the database this plan runs
	// against declined to describe, carried once for the whole diff and off
	// the wire.
	//
	// A comparison concludes nothing about what a read did not look at, so no
	// entry above carries it. A plan that recreates a table writes the new one
	// from the declaration, though, and a setting the reader left out -- on
	// YDB a TTL's run interval, changefeeds, column families and partitioning
	// options -- would go with the old table without a word. This is how a
	// planner sees that the table has one, and refuses the recreation.
	//
	// It is the read the plan runs against, so a reversal carries the same
	// read: a rollback recreates a table of that database too.
	CurrentNotDescribed coverage.Set `json:"-"`

	// CurrentTablesOutOfScope names the whole tables excluded by a selector.
	// They keep their names while a planner creates scratch tables.
	CurrentTablesOutOfScope []string `json:"-"`

	// CurrentOutOfScope holds the database parts the desired state leaves
	// unmanaged, including columns, indexes, constraints and triggers taken
	// out by an exclude selector. It also holds an undescribed trigger that
	// SQLite will have to restore after replacing its view.
	//
	// The comparison plans no changes to these parts. A
	// plan that writes a table anew to change it, as SQLite's does, writes
	// it from the declaration, which the selector left without them, and
	// the copy would drop each one without a word. This is how such a
	// planner carries them into the new table as they stand, or refuses the
	// rewrite where it cannot.
	//
	// It is the read the plan runs against, so a reversal carries the same
	// read.
	CurrentOutOfScope catalog.TableParts `json:"-"`

	// CurrentViewParts is what the read reported on each view and
	// materialized view beside its definition, options, owner and privileges:
	// column defaults and comments, indexes, triggers and rules, each whether
	// or not a selector left it out. It is carried once for the whole diff and
	// off the wire.
	//
	// A plan that drops a view and creates it again takes all of it. The
	// planner writes a declared index or trigger from the declaration, leaves
	// one the plan changes to its own step, and writes every other part from
	// here, so nothing the plan does not name as removed is lost.
	//
	// A reversal runs against the same database and carries the same parts.
	// There they also complete a view the forward change removed and the
	// rollback creates again.
	CurrentViewParts []catalog.ViewParts `json:"-"`

	// CurrentCreationPrivileges is what the default privileges of the role
	// that ran the read change on an object that role creates, carried once
	// for the whole diff and off the wire. An object a plan drops and creates
	// again starts with them beside the privileges the plan writes, and a
	// planner takes back the ones [SchemaDiff.CurrentGrants] does not hold.
	//
	// A reversal runs against the same database and carries the same list.
	CurrentCreationPrivileges []catalog.CreationPrivilege `json:"-"`

	// CurrentRemovalBlockers holds the key-bound [catalog.RemovalBlockerForeignKey]
	// facts for the SQL Server planner. A drop of the referenced key or unique
	// index can have no table operand, so the facts travel once for the whole
	// diff and stay off the wire. A reversal carries the same list. Provider
	// blockers travel with observed tables through the provider contract.
	CurrentRemovalBlockers []catalog.RemovalBlocker `json:"-"`

	// CurrentDatabasePath is the DatabasePath of the catalog read this plan
	// runs against, carried once for the whole diff and off the wire: the
	// absolute path a YDB plan names an object by where a statement takes no
	// other form -- a Serial column's sequence in ALTER SEQUENCE, the database
	// itself in GRANT on every line, and an object at the database root in
	// GRANT on a line without relative_grant_paths. A document comparison may
	// supply it from its explicit database URL. Empty when neither a read nor
	// that context supplies it; a plan that needs it then refuses.
	//
	// A reversal runs against the same database and carries the same path.
	CurrentDatabasePath string `json:"-"`

	// CurrentGrants is the read's grants: every privilege the read of the
	// database this plan runs against reported, one a selector left out of
	// the comparison included, carried once for the whole diff and off the
	// wire, for any planner that drops an object the schema keeps and creates
	// it again.
	//
	// A comparison plans only the grants that differ, so no entry above
	// carries the ones that agree. A plan that recreates an object needs them:
	// a table whose permissions live in its own access list, a rebuilt view,
	// or a routine replaced by DROP and CREATE. The drop takes the privileges
	// with the old object while the new one has none, and this is how a
	// planner gives them back.
	//
	// A reversal carries the original privileges under the identities it
	// replaces: a changed routine's grants name the forward change's new
	// signature so the rollback can restore them on the old one.
	CurrentGrants []GrantRef `json:"-"`

	// CurrentPartialRevokes is the read's rows that take a privilege away
	// rather than hold one, carried beside [SchemaDiff.CurrentGrants] and off
	// the wire: a SQL Server DENY, the REVOKE row SQL Server keeps for a
	// column revoked under a grant on its whole table, a ClickHouse partial
	// revoke. A privilege an object's owner revoked from itself is not one.
	//
	// A comparison plans none of them, because Ptah declares no such row. A
	// plan that drops an object the schema keeps and creates it again takes
	// them with the old object all the same, and this is how a planner writes
	// them again: the SQL Server plan denies again, after the CREATE, what was
	// denied on a routine it replaces.
	//
	// A reversal runs against the same database and carries the same rows.
	CurrentPartialRevokes []GrantRef `json:"-"`

	// CurrentRoutinePrivileges is what the read of the database this plan
	// runs against found granted on routines, to every account, carried once
	// for the whole diff and off the wire. The MySQL family reads it from
	// mysql.procs_priv, whose rows for a routine DROP PROCEDURE and DROP
	// FUNCTION delete; a plan that replaces a routine or restores a removed
	// routine grants them again after the CREATE. A refused read prevents the
	// replacement and the generation of a rollback for a routine removal.
	//
	// A reversal runs against the same database and carries the same
	// privileges.
	CurrentRoutinePrivileges catalog.RoutinePrivileges `json:"-"`

	// Features is every named feature object on each side, changed or not,
	// carried once for the whole diff and off the wire. A planner reads it
	// where a rule about one object depends on objects the change set does
	// not name: on YDB, the replica tables an async replication owns, and the
	// table and topic a transfer depends on.
	Features FeatureContext `json:"-"`

	// RLSEnabledTablesAdded is the tables that need RLS enabled, each carried
	// as its declaration; see [RLSEnabledTableChanges].
	RLSEnabledTablesAdded RLSEnabledTableChanges `json:"rls_enabled_tables_added"`

	// RLSEnabledTablesRemoved is the tables that need RLS disabled
	// (potentially dangerous - removes row-level security). A removed entry
	// carries the table name and nothing else, because the enablement being
	// removed is one no declaration describes.
	RLSEnabledTablesRemoved RLSEnabledTableChanges `json:"rls_enabled_tables_removed"`

	// RLSForceChanged is the tables whose FORCE ROW LEVEL SECURITY flag
	// changes. Each entry carries the declaration, and its Forced is the state
	// the change reaches: true plans FORCE, false plans NO FORCE. A table this
	// diff also enables is listed here only when the flag has to go off, since
	// the enablement itself carries a FORCE the declaration asks for; see
	// [RLSForceChanges].
	RLSForceChanged RLSForceChanges `json:"rls_force_changed"`

	// RolesAdded is the PostgreSQL roles that exist in the target schema and
	// not in the current database, each carrying its attributes; see
	// [RoleChanges].
	RolesAdded RoleChanges `json:"roles_added"`

	// RolesRemoved is the PostgreSQL roles that exist in the current database
	// and not in the target schema (potentially dangerous - may break existing
	// functionality). The comparison never fills it; see [RoleChanges] for
	// where a filled removal comes from.
	RolesRemoved RoleChanges `json:"roles_removed"`

	// RolesModified contains detailed information about roles that exist in both
	// schemas but have different definitions (attributes, passwords, etc.)
	RolesModified []RoleDiff `json:"roles_modified"`

	// RoleMembershipsAdded is every membership of a role in another the
	// target schema declares and the current database does not hold. Only a
	// target with capability.RoleMembership fills it. Each carries the options
	// the declaration states.
	RoleMembershipsAdded []RoleMembershipRef `json:"role_memberships_added,omitempty"`

	// RoleMembershipsModified is every membership both sides hold whose
	// options differ from the declaration's. See [RoleMembershipChange] for
	// how the comparison reads a declaration that states no option.
	RoleMembershipsModified []RoleMembershipChange `json:"role_memberships_modified,omitempty"`

	// RoleMembershipsRemoved is every membership the current database holds
	// between two roles the target schema declares, and the schema does not,
	// where the member states its memberships
	// ([schemamodel.Role.OwnsMemberships]). A membership in a role the schema
	// does not declare is left alone; see [RoleMembershipRef]. Each carries the
	// options the database holds, so the reverse of the change grants them
	// again.
	RoleMembershipsRemoved []RoleMembershipRef `json:"role_memberships_removed,omitempty"`

	// UnmanagedRoleMemberships is every membership the current database holds
	// between two roles the target schema declares, where the member does not
	// state member_of. They are diagnostics, not changes: Ptah plans no REVOKE
	// for a membership the declaration leaves to the server, a report writes
	// one line for each beside its result, and [SchemaDiff.HasChanges] does not
	// count them. The line is what tells a reader who deleted member_of from a
	// role that the plan kept its memberships. Options are left empty. Like
	// UnmanagedOwnerPrivileges it is not on the wire.
	UnmanagedRoleMemberships []RoleMembershipRef `json:"-"`

	// InvalidIndexesReplaced names each index in IndexesAdded and
	// IndexesRemoved that the plan builds again because the server does not use
	// the one it holds ([catalog.Index.Invalid]). It is a diagnostic beside
	// those changes, so a report can say why an index whose definition did not
	// change is rebuilt, and [SchemaDiff.HasChanges] does not count it. Like
	// UnmanagedOwnerPrivileges it is not on the wire.
	InvalidIndexesReplaced []IndexRef `json:"-"`

	// KeptTablesDeclared names, in order, the declared tables the comparison
	// left out because the server keeps each for another object
	// ([catalog.UnreadTable.Kept]). No statement creates such a table, and a
	// file an earlier read wrote may still declare one. It is a diagnostic, so
	// [SchemaDiff.HasChanges] does not count it. Like UnmanagedOwnerPrivileges
	// it is not on the wire.
	KeptTablesDeclared []string `json:"-"`

	// UnmanagedDenies is every SQL Server DENY the database holds on what the
	// target schema describes and does not declare, where the comparison
	// leaves it in place: only a target that holds every grant takes one away
	// ([SchemaDiff.DeniesRemoved]). They are diagnostics, not changes: a
	// report writes one line for each beside its result, and
	// [SchemaDiff.HasChanges] does not count them. Like
	// UnmanagedOwnerPrivileges they are not on the wire.
	UnmanagedDenies []GrantRef `json:"-"`

	// GrantsAdded contains PostgreSQL privilege grants that exist in the target
	// schema but not in the current database schema.
	GrantsAdded []GrantRef `json:"grants_added"`

	// GrantsRemoved contains PostgreSQL privilege grants that exist in the current
	// database schema for managed roles but not in the target schema.
	GrantsRemoved []GrantRef `json:"grants_removed"`

	// GrantOptionsAdded contains PostgreSQL privileges whose WITH GRANT OPTION
	// flag exists in the target schema but not in the current database schema.
	GrantOptionsAdded []GrantRef `json:"grant_options_added"`

	// GrantOptionsRevoked contains PostgreSQL privileges whose WITH GRANT OPTION
	// flag exists in the database but not in the target schema.
	GrantOptionsRevoked []GrantRef `json:"grant_options_revoked"`

	// DeniesAdded contains SQL Server DENY rows the target schema declares and
	// the database lacks, for any grantee; see
	// [ptah.run/core/schemamodel.Database.DeniedGrants]. WithOption is never
	// set on one.
	DeniesAdded []GrantRef `json:"denies_added,omitempty"`

	// DeniesRemoved contains SQL Server DENY rows the database holds and the
	// target schema does not declare, where the target holds every grant
	// ([ptah.run/config.CompareOptions.DesiredGrantsComplete]), as a read of
	// another database does. A plan takes each with a REVOKE, and a DENY on a
	// column whose grantee holds the permission on the whole object with a
	// GRANT on the column, which the server answers by keeping the object's
	// row alone where a REVOKE would leave a row that withholds the column.
	DeniesRemoved []GrantRef `json:"denies_removed,omitempty"`

	// GrantsDeniesTake is the column grants the target schema declares and the
	// database holds, of a permission that a DENY in DeniesAdded takes on
	// their whole object. A DENY on an object takes the grants of its
	// permission on the object's columns, and the server keeps a column grant
	// written after it, so a plan grants each one again after the DENY. A
	// column grant the target does not declare stays taken, whoever holds it,
	// as a DENY run by hand takes it. Like CurrentGrants it is planning
	// context and not on the wire.
	GrantsDeniesTake []GrantRef `json:"-"`

	// GrantsReplaced is the SQL Server grants the database holds that a DENY
	// in DeniesAdded takes the place of: the grantee's grant of the
	// permission on the same securable, or on the same column, that the
	// securable's owner gave, with its grant option. A grant another
	// principal gave from its own grant option is a row the DENY leaves in
	// place, and so is not one, and neither is a grant GrantsRemoved revokes. A reversal grants
	// each again after it takes the DENY away, so a rollback leaves the
	// grantee holding what it held before the DENY. Like CurrentGrants it is
	// planning context and not on the wire.
	GrantsReplaced []GrantRef `json:"-"`

	// DeniesReplaced is the SQL Server DENY rows the database holds that a
	// statement the plan runs takes the place of: a GRANT in GrantsAdded of
	// the permission on the same securable, or on the same column, and a
	// DENY in DeniesAdded on a whole object, which takes the DENY rows of its
	// permission on the object's columns. Only a row the securable's owner
	// gave is one, and a DENY DeniesRemoved takes away is not. A reversal denies each again. Like CurrentGrants it is
	// planning context and not on the wire.
	DeniesReplaced []GrantRef `json:"-"`
	// ConnectedRole is the role used to read a live PostgreSQL database. The
	// planner checks it before revoking grants made by another role. An offline
	// comparison leaves it empty, and it is not part of a report or saved plan.
	ConnectedRole string `json:"-"`
	// ConnectedRoleSuperuser means a PostgreSQL REVOKE runs as the object owner.
	ConnectedRoleSuperuser bool `json:"-"`
	// RolesNotInherited is [catalog.Database.RolesNotInherited] of the read.
	// The PostgreSQL planner acts as one of these roles, with SET ROLE, for a
	// statement on an object it has given to the role.
	RolesNotInherited []string `json:"-"`
	// CurrentOwners is the owner the read reported for each view,
	// materialized view and routine, changed or not, carried once for the whole
	// diff and off the wire. A view without a declared owner is unmanaged, and
	// so is every routine: nothing plans a change of its owner. A plan that
	// drops such an object and creates it again reads its owner here, because
	// the CREATE gives the object to the role that runs it, and a routine under
	// SECURITY DEFINER would run with that role's rights from then on. An owner whose role an exclude selector matches is
	// here too: the selector leaves the role unmanaged and does not move what
	// the role owns. A comparison with no read leaves it empty, and so
	// does one whose target does not manage the owner of that kind of object
	// ([ptah.run/core/platform/descriptor.StatementForms.ManagedOwners]),
	// since no plan for that target gives an owner back.
	//
	// A reversal runs against the same database and carries the same owners.
	CurrentOwners []OwnerRef `json:"-"`

	// RebuiltTypeColumns are the columns of the database whose type a change in
	// FeatureChanges drops and creates again. The server drops no type a column
	// has, so a planner refuses such a change before its first statement.
	RebuiltTypeColumns []TypeColumn `json:"-"`
	// ConnectedAccount is the account the read of the database ran as,
	// [ptah.run/catalog.Database.CurrentAccount]: on the MySQL family
	// CURRENT_USER(), user@host. The database-aware comparison entry points of
	// [ptah.run/migration/schemadiff], CompareWithDatabase and
	// CompareWithDatabaseInfo with their reporting variants, set it. Compare,
	// CompareWithDialect, CompareWithOptions and CompareSchemas leave it nil
	// whatever catalog they are given, so a diff they return is checked for no
	// definer.
	//
	// A plan applied through the same connection runs as this account, so a
	// view it writes again without a DEFINER clause takes it as its definer.
	// Beside [ViewDiff.PreviousDefiner] it tells a planner whether a
	// replacement changes whose privileges a view runs with. It points at an
	// empty string where the read did not record the account, which a planner
	// reads as unknown rather than as the same account. Nil means no database
	// read answers for the plan, as in a comparison of two descriptions, and a
	// planner checks no definer then. ConnectedRole cannot carry this: empty
	// is its offline value, so it has no way to say that a read recorded no
	// account.
	//
	// It is not on the wire: the same database read by another account
	// describes the same schema.
	ConnectedAccount *string `json:"-"`

	// ConstraintsAdded is the table-qualified definition of every constraint
	// this diff creates.
	//
	// A name list beside a parallel record list is explicitly NOT index-aligned:
	// each sorts independently, so a consumer has to correlate by name, and a
	// name with no record sends a planner looking in the declaration. The record
	// is the change (stokaro/ptah#2315).
	//
	// `constraints_added` carries the records, rather than an array of names
	// with the same records under `constraints_added_with_tables` beside it: one
	// field means one key, and the identity a consumer reads is on it.
	ConstraintsAdded ConstraintAdditions `json:"constraints_added"`

	// ConstraintsRemoved is the table-qualified identity of every constraint
	// this diff drops.
	//
	// A drop needs more than a name here, unlike a table's: MySQL spells
	// `ALTER TABLE <host> DROP FOREIGN KEY <name>` and needs the host and the
	// kind, so a name list beside a parallel record list -- not index-aligned
	// with it -- does not answer (stokaro/ptah#2315).
	//
	// `constraints_removed` carries the records, for the reason
	// `constraints_added` does.
	ConstraintsRemoved ConstraintRemovals `json:"constraints_removed"`

	// ForeignKeysRemovedWithTables carries the local and referenced column
	// definitions needed to order foreign-key drops before column removals. It
	// is a table-qualified subset of ConstraintsRemoved, correlated by
	// table and constraint name rather than slice position. It is supplemental:
	// an entry without a matching ConstraintsRemoved value is ignored
	// and does not independently make the diff non-empty. See [SupplementLists]
	// for what that means to a reader.
	ForeignKeysRemovedWithTables []ForeignKeyRemovalInfo `json:"foreign_keys_removed_with_tables" ptah:"supplement=constraints_removed"`

	// ConstraintCommentsChanged holds the comment transitions of the table
	// constraints both sides hold with the same definition, compared only
	// where the target stores a constraint's comment and reads it back.
	//
	// A constraint this diff adds, or drops and adds again because its
	// definition changed, is not here: the statement that adds it writes its
	// comment, and a new constraint has no other (stokaro/ptah#3678).
	ConstraintCommentsChanged []ConstraintCommentChange `json:"constraint_comments_changed"`

	// ConstraintsValidated names the CHECK and foreign key constraints the
	// database holds NOT VALID or disabled and the declaration holds
	// validated, which a plan completes with VALIDATE CONSTRAINT, or on
	// Oracle with ENABLE VALIDATE CONSTRAINT. A constraint this diff adds, or
	// drops and adds again, is not here. The reverse, a declaration that allows
	// NOT VALID against a validated constraint, is no change: the rows already
	// passed the check the declaration lets the server skip.
	ConstraintsValidated []ConstraintValidation `json:"constraints_validated"`

	// ConstraintsDisabled names the CHECK and foreign key constraints the
	// declaration holds disabled and the plan leaves enabled otherwise, which
	// a plan disables with NOCHECK CONSTRAINT on SQL Server: one the database
	// holds enabled, and one this diff adds, with its table or alone, which
	// the plan disables once it exists. A constraint the database holds
	// disabled already is not here.
	ConstraintsDisabled []ConstraintValidation `json:"constraints_disabled,omitempty"`

	// Matched is how many objects of each kind the comparison paired; see
	// [MatchedCounts]. With the additions and the removals above it says how
	// many objects of a kind either side holds within the comparison's scope.
	// It is not a change, and no planner reads it, so [SchemaDiff.HasChanges]
	// ignores it and the wire does not carry it.
	Matched MatchedCounts `json:"-"`

	// FeatureCounts is how many objects of each change kind the feature
	// owners compared, one entry per kind they counted, sorted by kind; see
	// [schemaext.ObjectCount]. An owner's change carries no direction a
	// reader could count, so the owner states its additions and removals
	// beside the objects it matched. A kind no entry names was not counted.
	// Like Matched, it is not a change and the wire does not carry it.
	FeatureCounts []schemaext.ObjectCount `json:"-"`
}

// ConstraintValidation names one constraint to validate, or, in
// [SchemaDiff.ConstraintsDisabled], to disable.
type ConstraintValidation struct {
	// TableName is the table the constraint belongs to, qualified the way
	// [ConstraintRemovalInfo.TableName] is.
	TableName string `json:"table_name"`
	// Name is the constraint's name as the database holds it.
	Name string `json:"name"`
	// Type is the constraint type, CHECK or FOREIGN KEY. It is set only with
	// GeneratedName.
	Type string `json:"type,omitempty"`
	// GeneratedName reports that the server chose Name because the
	// constraint's declaration gave none; see
	// [ptah.run/catalog.Constraint.GeneratedName]. Another database holding
	// the same constraint has another name for it, so a planner hands the
	// renderer the definition below to find it by, as it does for
	// [ConstraintRemovalInfo].
	GeneratedName bool `json:"generated_name,omitempty"`
	// Columns are a foreign key's columns in constraint order, and
	// ForeignTable the table it references, qualified as the database holds
	// it. They are set only with GeneratedName.
	Columns      []string `json:"columns,omitempty"`
	ForeignTable string   `json:"foreign_table,omitempty"`
	// CheckExpression, Deferrable and Initially are a CHECK's condition and
	// deferral as the database holds them, with Initially "deferred" or
	// "immediate". They are set only with GeneratedName.
	CheckExpression string `json:"check_expression,omitempty"`
	Deferrable      bool   `json:"deferrable,omitempty"`
	Initially       string `json:"initially,omitempty"`
	// HeldDisabled reports, in [SchemaDiff.ConstraintsValidated], that the
	// database holds the constraint disabled rather than only unvalidated:
	// the validation enables it, and a rollback disables it again.
	HeldDisabled bool `json:"held_disabled,omitempty"`
}

// ConstraintCommentChange is the comment transition of one table constraint.
type ConstraintCommentChange struct {
	// TableName is the table the constraint belongs to, qualified the way
	// [ConstraintRemovalInfo.TableName] is.
	TableName string `json:"table_name"`
	// Name is the constraint's name as the database holds it, which is the
	// spelling COMMENT ON CONSTRAINT has to address.
	Name string `json:"name"`
	// Current is what the database holds, empty when it holds none.
	Current string `json:"current"`
	// Desired is what the declaration asks for, empty to remove it.
	Desired string `json:"desired"`
}

// EffectiveIdentifierSemantics returns live semantics stored on the diff, or
// conservative offline rules for dialect when the diff has no live metadata.
func (d *SchemaDiff) EffectiveIdentifierSemantics(dialect string) identifier.Semantics {
	if d != nil && d.IdentifierSemantics != nil {
		return d.IdentifierSemantics.Normalize(dialect)
	}
	return identifier.ForDialect(dialect)
}

// HasChanges reports whether the diff holds any change a migration would have
// to carry out.
//
// It answers for every object kind the diff carries, so a caller does not have
// to read the fields itself. It is the check a CI pipeline or an automated
// deployment makes before deciding to generate and apply a migration.
//
// # Return Value
//
// Returns true when any of these carries an entry:
//
//   - tables, and the columns and per-table structure inside them
//   - enum types
//   - indexes
//   - constraints, whether named alone or with their owning table
//   - views and materialized views
//   - functions, procedures, and sequences
//   - triggers
//   - the objects a feature owner holds, such as domains and composite types
//   - synonyms
//   - extensions
//   - roles, grants, and grant options
//   - default privileges, and the grant options on them
//   - row-level security policies, and the tables RLS is enabled or disabled on
//   - SQL Server extended properties
//   - drops a selection blocked, [SchemaDiff.RemovalsBlocked], which leave the
//     plan unable to converge
//
// The method itself is the full set; the list above names the groups rather
// than each individual field.
//
// An enum whose values only stand in another order is no change unless the
// comparison asked for the order; see [EnumDiff.OrderAlone]. No plan changes such
// an order, so a caller that applies until there are no changes would not end
// otherwise. The two schemas are not equal then, and
// [SchemaDiff.EnumsKeepingOrder] says which enums differ.
//
// # Example Usage
//
//	runtime, err := builtin.New()
//	if err != nil { return err }
//	diff, err := schemadiff.CompareWithDialect(ctx, generated, database, "postgres", runtime)
//	if err != nil { return err }
//	if diff.HasChanges() {
//		log.Println("Schema changes detected, generating migration...")
//		statements, err := planner.GenerateSchemaDiffAST(ctx, runtime, diff, "postgres")
//		if err != nil {
//			return err
//	}
//		// Apply migration statements...
//	} else {
//		log.Println("No schema changes detected")
//	}
func (d *SchemaDiff) HasChanges() bool {
	return len(d.Renames) > 0 ||
		d.hasFeatureChanges() ||
		d.hasSchemaChanges() ||
		d.hasTableChanges() ||
		d.hasEnumChanges() ||
		d.hasIndexChanges() ||
		d.hasFunctionChanges() ||
		d.hasSequenceChanges() ||
		d.hasViewChanges() ||
		d.hasMaterializedViewChanges() ||
		d.hasTriggerChanges() ||
		d.hasRLSChanges() ||
		d.hasRoleChanges() ||
		d.hasConstraintChanges() ||
		len(d.ObjectCommentsChanged) > 0 ||
		len(d.RemovalsBlocked) > 0
}

// DeclaredRename changes the name of a table or of one of its columns.
type DeclaredRename struct {
	// Table is the qualified owner of a column rename. It is empty for a
	// table rename, whose From and To identify the table in the same schema.
	Table string `json:"table,omitempty"`
	From  string `json:"from"`
	To    string `json:"to"`
}

// String gives a compact description of the source and destination.
func (r DeclaredRename) String() string {
	if r.Table != "" {
		return r.Table + "." + r.From + " -> " + r.To
	}
	return r.From + " -> " + r.To
}

func (d *SchemaDiff) hasFeatureChanges() bool {
	return len(d.FeatureChanges) > 0
}

// The kinds of drop a [BlockedRemoval] withholds.
const (
	// BlockedDatabase is a MySQL or MariaDB database a whole-server
	// comparison would drop.
	BlockedDatabase = "database"
	// BlockedTable is a table.
	BlockedTable = "table"
	// BlockedFunction is a function a kept table's trigger executes, or one
	// a column default or a check constraint of a kept table calls.
	BlockedFunction = "function"
	// BlockedType is an enum type a column of a kept table has.
	BlockedType = "type"
	// BlockedDomain is a domain a column of a kept table is declared with.
	BlockedDomain = "domain"
	// BlockedSequence is a sequence a column default of a kept table draws
	// values from.
	BlockedSequence = "sequence"
)

// BlockedRemoval is one drop a comparison withheld; see
// [SchemaDiff.RemovalsBlocked].
type BlockedRemoval struct {
	// Kind is [BlockedDatabase], [BlockedTable], [BlockedFunction],
	// [BlockedType], [BlockedDomain] or [BlockedSequence].
	Kind string `json:"kind"`
	// Name is the object, spelled as the plan would name it in its DROP.
	Name string `json:"name"`
	// BlockedBy is the object the drop would remove, and why the selection
	// left it out. For a drop withheld because a kept table needs the object,
	// it is the blocker of the drop that keeps that table.
	BlockedBy catalog.SelectionBlocker `json:"blocked_by"`
	// NeededBy is the table, spelled as the plan would name it, that needs
	// this object and stays: one whose drop the selection blocks, or one kept
	// because such a table needs it. It is empty for a drop the selection
	// blocks itself.
	NeededBy string `json:"needed_by,omitempty"`
}

// SchemaChange is a schema whose attributes a whole-server comparison
// changes: on MySQL and MariaDB, the default character set and collation of a
// database, the attributes `ALTER DATABASE` sets.
type SchemaChange struct {
	// Name is the schema.
	Name string `json:"name"`
	// Charset and Collate are the values the desired state declares. A blank
	// one is an attribute the declaration leaves to the server, and it is not
	// changed.
	Charset string `json:"charset,omitempty"`
	Collate string `json:"collate,omitempty"`
	// CurrentCharset and CurrentCollate are the values the server holds.
	CurrentCharset string `json:"current_charset,omitempty"`
	CurrentCollate string `json:"current_collate,omitempty"`
}

// hasSchemaChanges reports whether a whole-server comparison creates, drops
// or changes a schema.
func (d *SchemaDiff) hasSchemaChanges() bool {
	return len(d.SchemasAdded) > 0 || len(d.SchemasRemoved) > 0 || len(d.SchemasModified) > 0
}

// hasTableChanges returns true if there are any table-related changes
func (d *SchemaDiff) hasTableChanges() bool {
	return len(d.TablesAdded) > 0 ||
		len(d.TablesRemoved) > 0 ||
		len(d.TablesModified) > 0
}

// hasEnumChanges returns true if there are any enum-related changes
func (d *SchemaDiff) hasEnumChanges() bool {
	return len(d.EnumsAdded) > 0 ||
		len(d.EnumsRemoved) > 0 ||
		slices.ContainsFunc(d.EnumsModified, func(enum EnumDiff) bool { return !enum.OrderAlone() })
}

// EnumsKeepingOrder are the modified enums whose values stand in another order
// than the declaration has and stay in it; see [EnumDiff.KeepsOrder]. A caller
// that reports no changes names them, because the two schemas are not equal.
func (d *SchemaDiff) EnumsKeepingOrder() []EnumDiff {
	var kept []EnumDiff
	for _, enum := range d.EnumsModified {
		if enum.KeepsOrder() {
			kept = append(kept, enum)
		}
	}
	return kept
}

// hasIndexChanges returns true if there are any index-related changes
func (d *SchemaDiff) hasIndexChanges() bool {
	return len(d.IndexesAdded) > 0 ||
		len(d.IndexesRemoved) > 0 ||
		len(d.IndexVisibilityChanged) > 0 ||
		len(d.IndexesRenamed) > 0 ||
		len(d.IndexCommentsChanged) > 0
}

// IndexRename is an index a plan renames in place; see
// [SchemaDiff.IndexesRenamed].
type IndexRename struct {
	// TableName is the table the index belongs to, qualified the way
	// [IndexRef.TableName] is.
	TableName string `json:"table_name"`
	// From is the name the database holds.
	From string `json:"from"`
	// To is the name the declaration gives the index.
	To string `json:"to"`
}

// IndexCommentChange is the comment transition of one index; see
// [SchemaDiff.IndexCommentsChanged].
type IndexCommentChange struct {
	// TableName is the table the index belongs to, qualified the way
	// [IndexRef.TableName] is.
	TableName string `json:"table_name"`
	// Name is the index's name once the plan's renames have run, or the
	// name of the index the plan drops.
	Name string `json:"name"`
	// From is the name the database holds for an index the plan renames,
	// and empty for any other index.
	From string `json:"from,omitempty"`
	// Current is the comment the database holds, empty for none.
	Current string `json:"current,omitempty"`
	// Desired is the comment the declaration asks for, empty for none.
	Desired string `json:"desired,omitempty"`
}

// IndexVisibilityChange is an index whose visibility to the optimizer
// changes; see [SchemaDiff.IndexVisibilityChanged].
type IndexVisibilityChange struct {
	// TableName is the table the index belongs to, qualified the way
	// [IndexRef.TableName] is.
	TableName string `json:"table_name"`
	// Name is the index's name as the database holds it.
	Name string `json:"name"`
	// Invisible is what the declaration asks for: true hides the index from
	// the optimizer, false shows it.
	Invisible bool `json:"invisible"`
}

// IndexAdditions returns a copy of the added index references.
func (d *SchemaDiff) IndexAdditions() []IndexRef {
	return d.IndexesAdded.Refs()
}

// IndexRemovals returns a copy of the removed index references.
func (d *SchemaDiff) IndexRemovals() []IndexRef {
	return slices.Clone(d.IndexesRemoved)
}

// SetIndexAdditions replaces the added indexes with a sorted copy.
//
// It takes the changes rather than their references: an addition renders a
// CREATE INDEX, and a reference is not enough to write one (stokaro/ptah#2315).
func (d *SchemaDiff) SetIndexAdditions(changes IndexChanges) {
	d.IndexesAdded = sortedIndexChanges(changes)
}

// sortedIndexChanges orders additions by table, then a clustered index ahead
// of the others of its table, then by name, so a plan lists them in one order
// whatever built them. SQL Server indexes a view only once it has a unique
// clustered index: measured on SQL Server 2025 (17.0.5065.9), a nonclustered
// index on a view without one answers Msg 1940, so a view's clustered index
// is created first whatever its name.
func sortedIndexChanges(changes IndexChanges) IndexChanges {
	if len(changes) == 0 {
		return nil
	}
	sorted := slices.Clone(changes)
	slices.SortFunc(sorted, func(a, b IndexChange) int {
		return cmp.Or(
			strings.Compare(a.TableName, b.TableName),
			cmp.Compare(clusteredRank(a.Index), clusteredRank(b.Index)),
			strings.Compare(a.Index.Name, b.Index.Name),
		)
	})
	return sorted
}

// clusteredRank orders an index of the type T-SQL's CLUSTERED makes ahead of
// every other index.
func clusteredRank(index schemamodel.Index) int {
	if strings.EqualFold(index.Type, "CLUSTERED") {
		return 0
	}
	return 1
}

// SetIndexRemovals replaces the removed index references with a sorted copy.
func (d *SchemaDiff) SetIndexRemovals(refs []IndexRef) {
	d.IndexesRemoved = sortedIndexRefs(refs)
}

// SetConstraintBackedIndexRemovals replaces the constraint-backed index
// removals with a sorted copy, in the same key order as SetIndexRemovals.
func (d *SchemaDiff) SetConstraintBackedIndexRemovals(refs []IndexRef) {
	d.ConstraintBackedIndexRemovals = sortedIndexRefs(refs)
}

// ConstraintBackedIndexRemovalSet keys ConstraintBackedIndexRemovals for the
// membership test a planner makes once per rendered drop. The references are
// the ones recorded in IndexesRemoved, so an exact match is the right test:
// both come from the same introspected index.
func (d *SchemaDiff) ConstraintBackedIndexRemovalSet() map[IndexRef]struct{} {
	set := make(map[IndexRef]struct{}, len(d.ConstraintBackedIndexRemovals))
	for _, ref := range d.ConstraintBackedIndexRemovals {
		set[ref] = struct{}{}
	}
	return set
}

// IndexRemovalsRebuiltAsUniqueConstraints keys the index removals whose object
// a UNIQUE constraint addition in the same plan puts back.
//
// This is the shape a rollback of a constraint-backed index replacement has:
// the up direction turned a UNIQUE constraint into a plain index, so the down
// direction drops that index and adds the constraint again — and ADD CONSTRAINT
// ... UNIQUE builds an index of the constraint's name, so the two collide on
// one name. PostgreSQL 17.10 answers the add with
// `relation "uq_users_email" already exists (SQLSTATE 42P07)` and MySQL 9.7.1
// with `Error 1061 (42000): Duplicate key name 'uq_users_email'` unless the
// drop runs first, and the planners emit constraint additions before index
// removals. A planner therefore emits the drop with the addition and skips it
// where it would otherwise have landed, which is what this set is for.
//
// The match is exact rather than semantics-folded: both sides name the same
// introspected object, recorded from one IndexRef by the reversal that built
// the addition.
func (d *SchemaDiff) IndexRemovalsRebuiltAsUniqueConstraints() map[IndexRef]struct{} {
	if len(d.ConstraintsAdded) == 0 || len(d.IndexesRemoved) == 0 {
		return nil
	}
	additions := make(map[IndexRef]struct{}, len(d.ConstraintsAdded))
	for _, add := range d.ConstraintsAdded {
		if add.Type != "UNIQUE" || add.TableName == "" {
			continue
		}
		additions[IndexRef{Name: add.Name, TableName: add.TableName}] = struct{}{}
	}
	set := make(map[IndexRef]struct{}, len(additions))
	for _, ref := range d.IndexesRemoved {
		if _, rebuilt := additions[ref]; rebuilt {
			set[ref] = struct{}{}
		}
	}
	return set
}

// IndexesTakenOver keys everything an addition of d takes over from, as the
// additions name it: what [IndexChange.Replaces], [ConstraintAdditionInfo.Replaces]
// and [ColumnDiff.Replaces] hold. A planner writes each removal in the statement of
// one of those additions, so the step that writes the other removals leaves these
// out. It is empty, never nil, where nothing is taken over.
func (d *SchemaDiff) IndexesTakenOver() map[IndexRef]struct{} {
	taken := make(map[IndexRef]struct{})
	add := func(refs []IndexRef) {
		for _, ref := range refs {
			taken[ref] = struct{}{}
		}
	}
	for _, change := range d.IndexesAdded {
		add(change.Replaces)
	}
	for _, info := range d.ConstraintsAdded {
		add(info.Replaces)
	}
	for _, table := range d.TablesModified {
		for _, column := range table.ColumnsModified {
			add(column.Replaces)
		}
	}
	return taken
}

func sortedIndexRefs(refs []IndexRef) []IndexRef {
	if len(refs) == 0 {
		return nil
	}
	sorted := slices.Clone(refs)
	slices.SortFunc(sorted, func(a, b IndexRef) int {
		if byTable := strings.Compare(a.TableName, b.TableName); byTable != 0 {
			return byTable
		}
		return strings.Compare(a.Name, b.Name)
	})
	return sorted
}

// hasFunctionChanges returns true if there are any function-related changes
func (d *SchemaDiff) hasFunctionChanges() bool {
	return d.FullText != nil || len(d.DefinedTypes) > 0 || len(d.Dictionaries) > 0 || len(d.FunctionsAdded) > 0 ||
		len(d.FunctionsRemoved) > 0 ||
		len(d.ProceduresRemoved) > 0 ||
		len(d.FunctionsModified) > 0
}

// hasSequenceChanges returns true if there are any sequence-related changes
func (d *SchemaDiff) hasSequenceChanges() bool {
	return len(d.SequencesAdded) > 0 ||
		len(d.SequencesRemoved) > 0 ||
		len(d.SequencesModified) > 0
}

func (d *SchemaDiff) hasViewChanges() bool {
	return len(d.ViewsAdded) > 0 ||
		len(d.ViewsRemoved) > 0 ||
		len(d.ViewsModified) > 0
}

func (d *SchemaDiff) hasMaterializedViewChanges() bool {
	return len(d.MaterializedViewsAdded) > 0 ||
		len(d.MaterializedViewsRemoved) > 0 ||
		len(d.MaterializedViewsModified) > 0
}

func (d *SchemaDiff) hasTriggerChanges() bool {
	return len(d.TriggersAdded) > 0 ||
		len(d.TriggersRemoved) > 0 ||
		len(d.TriggersModified) > 0
}

// hasRLSChanges returns true if there are any RLS-related changes
func (d *SchemaDiff) hasRLSChanges() bool {
	return len(d.RLSPoliciesAdded) > 0 ||
		len(d.RLSPoliciesRemoved) > 0 ||
		len(d.RLSPoliciesModified) > 0 ||
		len(d.RLSEnabledTablesAdded) > 0 ||
		len(d.RLSEnabledTablesRemoved) > 0 ||
		len(d.RLSForceChanged) > 0
}

// hasRoleChanges returns true if there are any role-related changes.
//
// Every list a role or a privilege lands in is named here. This is a
// hand-written disjunction with no reflection behind it, so a family the
// comparator fills and this function does not read makes a diff that carries
// changes answer false -- and every `--exit-code` pipeline built on
// [SchemaDiff.HasChanges] reports a synced schema.
func (d *SchemaDiff) hasRoleChanges() bool {
	return len(d.RolesAdded) > 0 ||
		len(d.RolesRemoved) > 0 ||
		len(d.RolesModified) > 0 ||
		len(d.RoleMembershipsAdded) > 0 ||
		len(d.RoleMembershipsModified) > 0 ||
		len(d.RoleMembershipsRemoved) > 0 ||
		len(d.GrantsAdded) > 0 ||
		len(d.GrantsRemoved) > 0 ||
		len(d.GrantOptionsAdded) > 0 ||
		len(d.GrantOptionsRevoked) > 0 ||
		len(d.DeniesAdded) > 0 ||
		len(d.DeniesRemoved) > 0
}

// hasConstraintChanges returns true if there are any constraint-related changes.
//
// One list per direction answers it. There were two — a name list and a
// table-qualified one, filled together by the comparator — so a caller that
// built a diff from the table-qualified half alone held a diff that carried
// constraints and answered false, and every check built on HasChanges reported
// a synced schema (stokaro/ptah#2315).
func (d *SchemaDiff) hasConstraintChanges() bool {
	return len(d.ConstraintsAdded) > 0 || len(d.ConstraintsRemoved) > 0 || len(d.ConstraintCommentsChanged) > 0 ||
		len(d.ConstraintsValidated) > 0 || len(d.ConstraintsDisabled) > 0
}

// TableDiff represents structural differences within a specific database table.
//
// This structure captures all types of changes that can occur to a table's structure,
// including column additions, removals, and modifications. It provides detailed
// information needed to generate appropriate ALTER TABLE statements.
//
// # Example Usage
//
//	tableDiff := difftypes.TableDiff{
//		TableName: "users",
//		ColumnsAdded: difftypes.ColumnChanges{
//			{Name: "email", Type: "VARCHAR(255)"},
//			{Name: "created_at", Type: "TIMESTAMP"},
//		},
//		ColumnsModified: []difftypes.ColumnDiff{
//			{ColumnName: "name", Changes: map[string]string{"type": "VARCHAR(100) -> VARCHAR(255)"}},
//		},
//	}
//
// The column lists carry each column's definition rather than its name; see
// [ColumnChanges] for why the definition travels on both directions.
type TableDiff struct {
	// ProjectionsRemoved lists the queries to remove before changing columns.
	ProjectionsRemoved []schemaext.TableProjection `json:"projections_removed,omitempty"`
	// ProjectionsAdded lists new or changed queries to build on the final columns.
	ProjectionsAdded []schemaext.TableProjection `json:"projections_added,omitempty"`
	// TableName is the name of the table being modified
	TableName string `json:"table_name"`

	// ColumnsAdded contains names of columns that need to be added to the table
	ColumnsAdded ColumnChanges `json:"columns_added"`

	// ColumnsRemoved contains the columns that need to be removed from the table
	// (potentially dangerous - may cause data loss)
	//
	// It carries the column's definition because the DOWN direction reads it:
	// `reverseTableDiffs` turns a removal into an addition, and the rollback
	// renders `ADD COLUMN` from what this carried.
	//
	// It deliberately carries no PRIMARY KEY and no FOREIGN KEY. Those belong
	// to the constraint comparison, which reports them for a dropped column
	// already; carrying them here as well is what made a rolled-back column
	// emit its foreign key twice, which PostgreSQL answers with `constraint
	// ... already exists` (stokaro/ptah#2404).
	ColumnsRemoved ColumnChanges `json:"columns_removed"`

	// UndoesAddedColumns reports that ColumnsRemoved are the columns the change
	// being rolled back adds. What they carry is then known from that change: the
	// default, the keys and the CHECK it wrote with them. SQL Server drops no
	// constraint with its column, so a planner for it removes those first, and
	// refuses to drop any other column, whose constraints it has not read. It
	// stays off the wire, as the rest of a reverse plan's operands do.
	UndoesAddedColumns bool `json:"-"`

	// Desired is everything the declaration says about this table.
	//
	// Most changes to a table are expressible as ALTER TABLE and need only
	// the column that moved, which the column lists carry. SQLite has a
	// class that is not: dropping a column, changing its type, adding a
	// constraint. There the table is rebuilt -- created afresh under a
	// temporary name, copied into, dropped, renamed -- and rebuilding it
	// means declaring it again, with its columns, its constraints, its
	// indexes and its triggers.
	//
	// A planner assembled that by filtering the whole declaration four times,
	// once per kind. The comparison holds the table and the declaration
	// together, so it assembles it once (stokaro/ptah#2315).
	//
	// Off the wire: `tables_modified` reports what CHANGED, and this is the
	// table it changed.
	Desired schemacapture.TableDeclaration `json:"-"`

	// Current captures the table and its observed children before the change.
	Current schemacapture.TableObservation `json:"-"`

	// ColumnsModified contains detailed information about columns that exist in both
	// schemas but have different properties (type, constraints, defaults, etc.)
	ColumnsModified []ColumnDiff `json:"columns_modified"`

	// ConstraintsAdded contains names of constraints that need to be added to the table
	ConstraintsAdded []string `json:"constraints_added"`

	// ConstraintsRemoved contains names of constraints that need to be removed from the table
	// (potentially dangerous - may affect data integrity)
	ConstraintsRemoved []string `json:"constraints_removed"`

	// CommentChange carries the table's comment transition, and is nil when the
	// comment is unchanged.
	//
	// Both sides, because a comment the database holds and the declaration
	// does not is a REMOVAL, and only the current state says so. A planner given the desired side alone cannot tell "no
	// comment was declared, and none exists" from "no comment was declared, and
	// one is there to drop" -- and the second is the case that made a changed
	// comment report `Schema is synced` forever (stokaro/ptah#2168).
	CommentChange *CommentChange `json:"comment_change,omitzero"`

	// CollationChange carries the change of the table's default collation, and
	// is nil when it is unchanged or not compared. A comparison compares it on
	// a target whose preparation resolves the declaration's default collation
	// ([ptah.run/core/schemapreparation.Table.DefaultCollation]), MySQL and
	// MariaDB. The change leaves the collation of every existing column as it
	// is; a column that takes the table's default is reset by a change of its
	// own in ColumnsModified.
	CollationChange *CollationChange `json:"collation_change,omitzero"`

	// FeatureChanges carries owner-defined changes to individual table-owned subjects.
	FeatureChanges []schemaext.ChangeRecord `json:"feature_changes,omitzero"`

	// ColumnKeyNames holds the name each column that gains its own UNIQUE
	// takes on the target, keyed by column name: a column added with UNIQUE,
	// and a column whose uniqueness changes to UNIQUE.
	//
	// The server names the key itself, and the name depends on what else the
	// schema holds: PostgreSQL numbers `<table>_<column>_key` where another
	// relation or constraint of the schema holds it, and MySQL and MariaDB
	// number the column's name where another index of the table does. The
	// comparison derives the name from the names the desired state holds,
	// which is the name it reads back as the column's key, and a planner that
	// writes the name takes it from here. Measured on PostgreSQL 18.6, `ALTER
	// TABLE c ADD CONSTRAINT c_x_key UNIQUE (x)` beside a unique index c_x_key
	// is refused, and Atlas CE v1.3.0 writes c_x_key1.
	//
	// It is nil where no column gains a key, on an engine whose naming Ptah has
	// not measured, and in a diff built by hand; a planner then writes the name
	// the server tries first. It rides off the wire, like Desired.
	ColumnKeyNames map[string]string `json:"-"`

	// ServerNamedChecks holds, for each CHECK the database holds under a name
	// the server chose that the comparison pairs with a declared CHECK of
	// another name, the name of that declared CHECK, keyed by the held name.
	// The declared name is empty where the declaration leaves the CHECK for
	// the server to name, as a description of a database read does.
	//
	// The comparison decides the pairing, asking the target how it stores a
	// declared condition where it can. A planner that moves such a CHECK out
	// of the way of a column change adds it back under the declared name, so
	// the next comparison pairs the two by name, and it reads the pairing here
	// rather than recognizing the conditions a second time. SQL Server stores
	// s IN ('x', 'a') as ([s]='a' OR [s]='x'), and a second recognizer that
	// compares less exactly than the server pairs that CHECK with a
	// declaration of s = 'A' OR s = 'X' and swaps the two names.
	//
	// It is nil where the comparison pairs no such CHECK, and in a diff built
	// by hand. It rides off the wire, like ColumnKeyNames.
	ServerNamedChecks map[string]string `json:"-"`

	// CheckNameHolders holds, for each declared name in ServerNamedChecks, the
	// constraints the database holds under that name, keyed by the declared
	// name. It lists them in every schema, and a planner keeps those in the
	// schema of the table. A default appears as a constraint of type DEFAULT
	// on the table of its column ([catalog.Column.DefaultConstraintName]).
	// Names compare without regard to case.
	//
	// The comparison reads the whole database. A constraint of a table the
	// diff does not change, such as a key the declaration leaves unnamed,
	// which keeps the name the database gave it, is in no other field, and
	// SQL Server refuses a second constraint of a name in a schema with error
	// 2714. A planner that adds such a CHECK back under the declared name
	// reads the holders here.
	//
	// It is nil where no constraint holds a declared name, and in a diff built
	// by hand. It rides off the wire, like ServerNamedChecks.
	CheckNameHolders map[string][]catalog.Constraint `json:"-"`
}

// HasChanges reports whether the table diff changes anything: a column added,
// removed or modified, a constraint added or removed, the table's comment, or
// an owner's change to a subject of the table. TableName, Desired, Current,
// ColumnKeyNames and ServerNamedChecks describe the table a change is made to
// and are not changes of their own, so a table diff carrying only them reports
// false. A nil table diff
// reports false.
//
// A comparison lists a table among [SchemaDiff.TablesModified] only when this
// holds, and a filter that takes changes out of a table diff, such as a diff
// policy that skips column drops, drops the table diff when this stops holding.
func (d *TableDiff) HasChanges() bool {
	return d != nil && (len(d.ColumnsAdded) > 0 || len(d.ColumnsRemoved) > 0 ||
		len(d.ColumnsModified) > 0 ||
		len(d.ConstraintsAdded) > 0 || len(d.ConstraintsRemoved) > 0 ||
		d.CommentChange != nil || d.CollationChange != nil || len(d.ProjectionsAdded) > 0 || len(d.ProjectionsRemoved) > 0 ||
		len(d.FeatureChanges) > 0)
}

// Rounding describes a column conversion that can round or cut the values it
// converts or remove their time zone or offset; see [ColumnDiff.Rounding]. The
// type pair identifies the loss, including when fractional precision stays
// unchanged, and which kind it is: fewer digits after the point, fewer
// significant digits, no time of day, or no zone.
type Rounding struct {
	// CodePageConversion marks a SQL Server collation change between
	// character types that can translate code pages. The scan checks whether
	// the destination loses characters or cuts the value to fit.
	CodePageConversion bool `json:"code_page_conversion,omitempty"`
	// Temporal reports a temporal type, or an array of one. False reports a
	// number: a decimal under a decimal, an integer or a floating-point type,
	// or an integer or floating-point type under a floating-point type.
	Temporal bool `json:"temporal,omitempty"`
	// HeldType is the type held before this conversion: the catalog spelling
	// for a forward change, or the forward plan's type for its rollback.
	HeldType string `json:"held_type"`
	// DeclaredType is the type the plan converts the column to, as the plan's
	// statement spells it.
	DeclaredType string `json:"declared_type"`
	// Unread reports a conversion whose values Ptah cannot read: one type
	// holds numbers or times and the other is a type Ptah reads no values of,
	// such as a PostgreSQL domain. Whether it rounds or cuts a value is not
	// known, so a plan refuses it unless the rounding was asked for.
	Unread bool `json:"unread,omitempty"`
}

// ColumnDiff represents specific property changes within a database column.
//
// This structure captures the detailed differences between the current column
// definition and the target column definition. Each change is represented as
// a key-value pair showing the transition from old value to new value.
//
// # Change Types
//
// Common change types include:
//   - "type": Data type changes (e.g., "VARCHAR(100) -> VARCHAR(255)")
//   - "nullable": Nullability changes (e.g., "true -> false")
//   - "primary_key": Primary key constraint changes (e.g., "false -> true")
//   - "unique": Unique constraint changes (e.g., "false -> true")
//   - "default": Default value changes (e.g., "'old' -> 'new'")
//
// # Example Usage
//
//	columnDiff := ColumnDiff{
//		ColumnName: "email",
//		Changes: map[string]string{
//			"type": "VARCHAR(100) -> VARCHAR(255)",
//			"nullable": "true -> false",
//			"unique": "false -> true",
//		},
//	}
type ColumnDiff struct {
	// SerialSequence names the sequence the plan creates for a plain column the
	// declaration makes serial. A planner moves it past the values the column
	// holds once it owns the column, and the next insert collides with none.
	SerialSequence string `json:"serial_sequence,omitempty"`

	// SerialSequenceSchema is the schema of SerialSequence where that is not
	// the table's own schema. Only a rollback fills it, for a column whose
	// default drew from a sequence of another schema that the forward change
	// dropped.
	SerialSequenceSchema string `json:"serial_sequence_schema,omitempty"`

	// ColumnName is the name of the column being modified
	ColumnName string `json:"column_name"`

	// Changes maps change types to their old->new value transitions
	// Format: "change_type" -> "old_value -> new_value"
	Changes map[string]string `json:"changes"`

	// TypeNarrows reports that a value the column holds may not fit its new type, as
	// the engine reads the two: a bare `timestamp` holds six fractional-second digits
	// on PostgreSQL and none on MySQL, so the transition alone cannot say.
	TypeNarrows bool `json:"type_narrows,omitempty"`

	// PreviousType is the type the column holds, as the catalog spells it. The `type`
	// entry of Changes may hold a folded spelling with the size gone, which is no input
	// to a rule about sizes: `varchar -> char(10)` reads as a narrowing whatever the
	// varchar held. A nonempty value also means the comparison evaluated
	// TypeNarrows for this engine, including a false answer; safety uses the
	// displayed transition only when no such answer is available.
	PreviousType string `json:"previous_type,omitempty"`

	// Rounding is set when the column's new type changes a value it converts
	// without an error, or removes a time zone or offset. Such a type keeps
	// fewer fractional digits (a lower decimal scale, a decimal under an
	// integer, lower fractional-second precision, an interval ending at a
	// coarser field), fewer significant digits (a number under a
	// floating-point type whose mantissa is shorter than the number's
	// digits, or a floating-point number under a decimal or an integer), or
	// no time of day (a zone-free timestamp under a date). A
	// zone-free type loses an offset or the unambiguous instant a zoned type
	// holds even when its digits fit. An array whose element type changes
	// this way is set too, on an engine whose arrays have element types, and
	// so is a ClickHouse Map, Tuple or Variant one of whose element types
	// does. It is nil for other changes.
	Rounding *Rounding `json:"rounding,omitempty"`

	// ReverseRounding describes the same conversion in the rollback direction
	// when it changes a value as Rounding describes. A
	// widening or adding a zone can have no Rounding and still need this check
	// once the column holds new values. It is nil when neither loss applies.
	ReverseRounding *Rounding `json:"reverse_rounding,omitempty"`

	// CharsetChange carries the change of the column's character set that a
	// change of its collation makes, and is nil where the character set stays
	// or the comparison cannot name both sides. A server converts every value
	// the column holds to the new character set, so the change can fail on a
	// value, or lose characters. The `collation` entry of Changes carries the
	// collations.
	CharsetChange *CharsetChange `json:"charset_change,omitzero"`

	// PreviousGeneratedKind is the generated kind of the column the comparison
	// changes the generation of, as the catalog names it, and empty for a
	// column that is not generated or whose generation holds. A renderer reads
	// it where the statement depends on the kind the column has: ClickHouse
	// makes a MATERIALIZED column ordinary with REMOVE MATERIALIZED, and an
	// EPHEMERAL one with a DEFAULT it then removes.
	PreviousGeneratedKind string `json:"previous_generated_kind,omitempty"`

	// CommentChange carries the column's comment transition, and is nil when
	// the comment is unchanged.
	//
	// It is a field of its own rather than an entry in Changes because a
	// comment is prose: it can contain the " -> " the map's format uses as a
	// separator, and it can be empty, which that format cannot tell from
	// absent. Both distinctions are the ones a planner needs.
	CommentChange *CommentChange `json:"comment_change,omitzero"`

	// NotNullConstraintNameChange carries the column's NOT NULL constraint name
	// transition, and is nil when the declaration does not manage the name.
	//
	// Nil is the common case and means "leave it alone", not "they match".
	// PostgreSQL 18 names EVERY NOT NULL and provides no catalog flag
	// separating an author-supplied name from a generated one, so a plain
	// `NOT NULL` declaration sits opposite a server-generated name on every
	// column. Comparing those would report a difference on every table nobody
	// changed (stokaro/ptah#2161).
	NotNullConstraintNameChange *NotNullConstraintNameChange `json:"not_null_constraint_name_change,omitzero"`

	// ReleasedNotNullConstraintName is the name the database holds for the NOT NULL
	// of a column this change makes nullable, and is empty otherwise.
	//
	// The column holds the name until its own statement runs, so a statement ahead
	// of that one cannot give the name to another column. It rides off the wire: it
	// is an operand of the plan, like Desired, and the display shape already says the
	// column became nullable.
	ReleasedNotNullConstraintName string `json:"-"`

	// CurrentNotNullFromKey reports that the NOT NULL of the column the database
	// holds comes from its primary key alone ([catalog.Column.NotNullFromKey]),
	// so a plan that takes the key away leaves the column nullable. A rollback
	// sets it on a column its forward change makes the key from nullable,
	// since that plan leaves the NOT NULL to the key. A planner reads it only
	// for a target whose key owns the NOT NULL it gives
	// ([ptah.run/core/platform/descriptor.Comparison.KeyOwnsNotNull]). It is an operand of the plan
	// like Desired and rides off the wire.
	CurrentNotNullFromKey bool `json:"-"`

	// DesiredOwnNotNull reports that the column the change moves to holds a NOT
	// NULL of its own beside the primary key the change gives it. A plan
	// otherwise leaves such a column's NOT NULL to the key, on a target whose
	// key owns the NOT NULL it gives ([ptah.run/core/platform/descriptor.Comparison.KeyOwnsNotNull]).
	// The schema model cannot say it, so only a rollback sets it: the database
	// held the constraint before the forward change took the key away, and
	// adding the key back does not restore it. It is an operand of the plan
	// like Desired and rides off the wire.
	DesiredOwnNotNull bool `json:"-"`

	// DesiredNotNullFromKey reports that the column the change moves to is NOT
	// NULL only because a table-level primary key covers it: the declaration
	// writes the key apart from the column and leaves the column nullable. A
	// planner reads it only for a target whose key owns the NOT NULL it gives
	// ([ptah.run/core/platform/descriptor.Comparison.KeyOwnsNotNull]), where a
	// plan that adds the key leaves the column's NOT NULL to it, as a CREATE
	// TABLE does, and a rollback of that plan leaves the column's nullability
	// to the key's removal. It is an operand of the plan like Desired and
	// rides off the wire.
	DesiredNotNullFromKey bool `json:"-"`

	// CurrentSequenceRestart is the value the database's last RESTART of this
	// Serial column's sequence moved it to, carried with a change to the
	// sequence's start or increment and empty otherwise. YDB replays that
	// restart on every later ALTER SEQUENCE, so the next insert can land on a
	// key a row already holds, and a plan refuses the change where this is
	// set. A reversal runs against the same database and carries the same
	// value.
	CurrentSequenceRestart string `json:"current_sequence_restart,omitempty"`

	// OwnedDefaultSequence names the sequence the column's default draws from
	// when the default changes, where the column also owns that sequence and the
	// plan keeps it. It is empty otherwise. CockroachDB answers such a change with
	// an internal error while the sequence has that owner, so a planner for it
	// detaches the sequence and attaches it again around the change. A reversal
	// starts from the other default and carries none.
	OwnedDefaultSequence string `json:"owned_default_sequence,omitempty"`

	// OwnedSequence names the sequence a serial column owns, in the column's
	// schema, when Changes holds `sequence_type`: the change of that sequence's
	// integer type, which ALTER COLUMN TYPE does not make. It is empty otherwise.
	// The name is the one the database holds, which a renamed table or column
	// leaves as it was. A reversal changes the same sequence back and carries the
	// same name.
	OwnedSequence string `json:"owned_sequence,omitempty"`

	// Desired is the column as the declaration writes it, with embedded fields
	// already folded in.
	//
	// Changes says WHAT moved, in a form a person reads: `type` maps to
	// `"INTEGER -> BIGINT"`. It is not what a planner renders from. Rendering
	// `ALTER COLUMN` needs the column itself -- its type, default, nullability,
	// collation, identity and generated expression -- and reading `" -> "` back
	// out of a display string would recover a fraction of that.
	//
	// So the planner resolved the column instead: struct name for the table,
	// embedded-field fold over the whole declaration, then a linear scan for the
	// column. A resolution that failed emitted `ERROR: Could not find field
	// definition ...` as a COMMENT in the migration and moved on, which is a
	// column silently left as it was (stokaro/ptah#2315).
	//
	// It rides off the wire. `columns_modified` is a display shape and stays
	// one; this is the operand behind it.
	Desired schemamodel.Field `json:"-"`

	// Replaces names the indexes the own UNIQUE this change gives the column takes
	// over from on its table, as [IndexChange.Replaces] does for an index: the key is
	// an index on a server that fills this, and the server drops an index it built
	// for a foreign key over the column once the key is in. It is nil for a change
	// that gives the column no key. It rides off the wire, like Desired.
	Replaces []IndexRef `json:"-"`
}

// NotNullConstraintNameChange is one column's NOT NULL constraint name
// transition.
//
// Desired is never empty: an omitted name leaves the actual one unmanaged and
// produces no change at all. Current may be empty on a target that had no name
// to report.
type NotNullConstraintNameChange struct {
	// Current is the name the database holds.
	Current string `json:"current"`
	// Desired is the name the declaration asks for.
	Desired string `json:"desired"`
}

// CommentChange is one object's comment transition.
//
// An empty string on either side means no comment. The engines agree on that
// much even though they disagree on everything else here: PostgreSQL and Oracle
// store an empty comment as NULL, and MySQL reports an absent one as the empty
// string, so neither has a state between "no comment" and "a comment that says
// nothing".
type CommentChange struct {
	// Current is what the database holds, empty when it holds none.
	Current string `json:"current"`
	// Desired is what the declaration asks for, empty to remove it.
	Desired string `json:"desired"`
}

// CollationChange is the transition of a table's default collation. Both
// sides are collation names as the server and the declaration spell them.
type CollationChange struct {
	// Current is the collation the database holds.
	Current string `json:"current"`
	// Desired is the collation the declaration resolves to.
	Desired string `json:"desired"`
	// Charset carries the change of the table's default character set that
	// the change of collation makes, and is nil where the character set stays
	// or the comparison cannot name both sides.
	Charset *CharsetChange `json:"charset,omitzero"`
}

// CharsetChange is the transition of a character set, named as the server
// stores it.
type CharsetChange struct {
	// Current is the character set the database holds.
	Current string `json:"current"`
	// Desired is the character set the declaration resolves to.
	Desired string `json:"desired"`
}

// CommentedObjectKind names the kind of object an [ObjectCommentChange] is
// about.
type CommentedObjectKind string

// The kinds whose comment an [ObjectCommentChange] carries.
const (
	CommentedView      CommentedObjectKind = "view"
	CommentedSequence  CommentedObjectKind = "sequence"
	CommentedEnumType  CommentedObjectKind = "enum_type"
	CommentedFunction  CommentedObjectKind = "function"
	CommentedProcedure CommentedObjectKind = "procedure"
	CommentedMatView   CommentedObjectKind = "materialized_view"
	CommentedTrigger   CommentedObjectKind = "trigger"
	CommentedPolicy    CommentedObjectKind = "policy"
	CommentedSchema    CommentedObjectKind = "schema"
	CommentedRole      CommentedObjectKind = "role"
)

// ObjectCommentChange is the comment transition of one object that is neither
// a table nor a column. Those two carry theirs on [TableDiff] and
// [ColumnDiff], because a table and its columns are altered through one
// statement per table on some engines, which these objects are not.
type ObjectCommentChange struct {
	// Kind says which kind of object Name names.
	Kind CommentedObjectKind `json:"kind"`
	// Name is the object's name as the declaration qualifies it. An
	// extension's, a schema's and a role's name carries no schema, and a
	// trigger's and a policy's is scoped to Table.
	Name string `json:"name"`
	// Table is the table a trigger or a policy belongs to, and empty for
	// every other kind.
	Table string `json:"table,omitempty"`
	// Arguments is the argument list that addresses a function or a
	// procedure, as the database records its identity, and nil for every
	// other kind and for a routine whose identity nothing recorded.
	Arguments *string `json:"arguments,omitempty"`
	// Current is what the database holds, empty when it holds none.
	Current string `json:"current"`
	// Desired is what the declaration asks for, empty to remove it.
	Desired string `json:"desired"`
}

// EnumDiff is the change of an enum type both sides hold.
//
// PostgreSQL compares and sorts an enum by the order of its values, so the
// order is part of the type. It has a statement that adds a value at a place
// in the order, and none that removes a value or moves one: to lose or move a
// value a type is created again, and every column of the type is converted;
// see [EnumDiff.Rebuilds]. MySQL and MariaDB keep the values in the type of
// each column and report no EnumDiff of their own.
type EnumDiff struct {
	// EnumName is the name of the enum type being modified
	EnumName string `json:"enum_name"`

	// ValuesAdded are the values only the declaration holds, in the order the
	// declaration gives them.
	ValuesAdded []string `json:"values_added"`

	// ValuesRemoved are the values only the database holds, in the order the
	// type holds them.
	ValuesRemoved []string `json:"values_removed"`

	// Reordered reports that values both sides hold stand in another order in
	// the declaration.
	Reordered bool `json:"reordered,omitempty"`

	// RebuildForOrder asks a plan to create the type again for its order alone,
	// carried off the wire; see [ptah.run/config.CompareOptions].RebuildReorderedEnums.
	// Without it a plan leaves the order as it is and says so in a comment.
	RebuildForOrder bool `json:"-"`

	// ReorderRequest is how the caller asks for RebuildForOrder, carried off the
	// wire, which the note about an order left as it is names. Empty names no
	// way to ask.
	ReorderRequest string `json:"-"`

	// HeldValues and DeclaredValues are all values of each side in order,
	// carried off the wire. They say where an added value goes, and a reversal
	// exchanges them. A diff built by hand may leave them empty: an added value
	// then goes to the end of the type.
	HeldValues     []string `json:"-"`
	DeclaredValues []string `json:"-"`

	// Schema is the schema the database holds the type in, and Namesakes are the
	// schemas of the other types of its name on either side, carried off the
	// wire. They say whether a signature or a definition that names the type
	// without a schema means this one. A diff built by hand may leave them
	// empty: the schema in EnumName counts then, or the default one.
	Schema    string   `json:"-"`
	Namesakes []string `json:"-"`

	// Access is who owns the type and who may use it, carried off the wire. A
	// plan that creates the type again gives the new one the same owner and
	// privileges. Nil says nothing about either.
	Access *catalog.TypeAccess `json:"-"`

	// AddedValuesStay reports that the rollback of the change leaves ValuesAdded
	// in the type, carried off the wire. The change then has to run on a type
	// that holds them already, because a migration may run again after its
	// rollback.
	AddedValuesStay bool `json:"-"`

	// Conversions are the tables that hold a column of the type or of an array
	// of it, carried off the wire, each with the type change that converts
	// those columns to the type created again.
	//
	// They are the columns the database holds, whatever else the diff does to
	// them, since they and nothing else keep the old type in use. A plan leaves
	// out a column the same diff removes or gives another type.
	Conversions []TableDiff `json:"-"`
}

// Rebuilds reports whether a plan creates the type again: it loses a value, or
// its values change their order and somebody asked for that change.
func (d EnumDiff) Rebuilds() bool {
	return len(d.ValuesRemoved) > 0 || d.Reordered && d.RebuildForOrder
}

// KeepsOrder reports whether a plan leaves the values in another order than the
// declaration has: the type is not created again, and no other statement moves
// a value.
func (d EnumDiff) KeepsOrder() bool { return d.Reordered && !d.Rebuilds() }

// OrderAlone reports whether the order [EnumDiff.KeepsOrder] is about is all that
// differs, so that a plan has nothing to do for the enum.
func (d EnumDiff) OrderAlone() bool { return d.KeepsOrder() && len(d.ValuesAdded) == 0 }

// Reverse is the change that takes the type back, without Conversions: which
// columns the type has then depends on what else is taken back. A type that
// loses a value is created again in the declared order, so its reverse brings
// the held order back, whether or not somebody asked for a change of order.
func (d EnumDiff) Reverse() EnumDiff {
	return EnumDiff{
		EnumName: d.EnumName, ValuesAdded: slices.Clone(d.ValuesRemoved), ValuesRemoved: slices.Clone(d.ValuesAdded), Reordered: d.Reordered,
		RebuildForOrder: d.RebuildForOrder || len(d.ValuesRemoved) > 0, ReorderRequest: d.ReorderRequest,
		HeldValues: slices.Clone(d.DeclaredValues), DeclaredValues: slices.Clone(d.HeldValues),
		Schema: d.Schema, Namesakes: slices.Clone(d.Namesakes), Access: d.Access, AddedValuesStay: false,
	}
}

// FunctionDiff represents changes to PostgreSQL function definitions.
//
// This structure captures modifications to function definitions, including changes
// to parameters, return types, function body, and function attributes like security
// and volatility. Function modifications typically require dropping and recreating
// the function in PostgreSQL.
//
// # Function Change Types
//
// Common function changes include:
//   - **Parameters**: Changes to function parameter list
//   - **Returns**: Changes to return type
//   - **Body**: Changes to function implementation
//   - **Language**: Changes to function language (rare)
//   - **Security**: Changes between DEFINER and INVOKER
//   - **Volatility**: Changes between STABLE, IMMUTABLE, and VOLATILE
//
// # Example Usage
//
//	functionDiff := FunctionDiff{
//		FunctionName: "get_user_count",
//		Changes: map[string]string{
//			"parameters": "() -> (tenant_id TEXT)",
//			"body": "SELECT COUNT(*) FROM users -> SELECT COUNT(*) FROM users WHERE tenant_id = tenant_id_param",
//			"volatility": "VOLATILE -> STABLE",
//		},
//	}
type FunctionDiff struct {
	// FunctionName is the name of the function being modified
	FunctionName string `json:"function_name"`

	// Changes maps change types to their old->new value transitions
	// Format: "change_type" -> "old_value -> new_value"
	Changes map[string]string `json:"changes"`

	// FeatureChanges carries owner-defined changes to settings attached to
	// this routine, in the order the comparison reported them, such as the
	// principal a SQL Server routine runs as. Each requires replacing the
	// routine, which renders from Desired and carries the settings with it.
	FeatureChanges []schemaext.ChangeRecord `json:"feature_changes,omitzero"`

	// Desired is the function this change asks the database to hold.
	//
	// A modification renders as CREATE OR REPLACE, or as a drop and a create
	// where the server refuses the replacement, and the change map records
	// what differs rather than the body and attributes the new definition needs.
	// Carrying the declaration is what lets the planner write it without being
	// handed the schema it came out of (stokaro/ptah#2315).
	//
	// It is the declaration as written, NOT the copy the comparison folds. The
	// comparison canonicalizes case and normalizes MySQL type spellings on both
	// sides so that two spellings of one function converge; rendering from that
	// copy would write Ptah's normalization into the user's DDL.
	//
	// It stays off the wire. The change map is the change; this is the operand.
	Desired schemamodel.Function `json:"-"`

	// CurrentSignature is the argument list that addresses the routine as the
	// database holds it now.
	//
	// PostgreSQL refuses some changes through CREATE OR REPLACE: a different
	// return type is answered with `cannot change return type of existing
	// function` (SQLSTATE 42P13). A planner reconciles such a change as a DROP
	// followed by a CREATE, and the DROP runs
	// against the routine as it stands. When the name is overloaded only the
	// argument list selects it; a bare name is refused as not unique
	// (stokaro/ptah#3288).
	//
	// It is the catalog's identity list where the reader supplies one, and the
	// recorded parameters otherwise. Desired.Parameters is not a substitute,
	// because it describes the routine the change creates rather than the one
	// the database holds. An empty list means a routine that takes no
	// arguments, which the DROP writes as `f()`; nil means no producer recorded
	// an identity, and the DROP names the routine alone.
	//
	// It stays off the wire, like Desired.
	CurrentSignature *string `json:"-"`

	// CurrentName is the name of the routine the database holds now, as the
	// read reports it, which names the schema the routine is in.
	// FunctionName and Desired.Name spell the name as the declaration does,
	// and a declaration may leave the schema out.
	//
	// A rollback restores the routine the database held, and finds the
	// definition it restores by this name, the routine's kind and
	// CurrentSignature, and a rollback that finds none is refused. Empty
	// means no producer recorded the name, and FunctionName stands for it.
	//
	// It stays off the wire, like Desired.
	CurrentName string `json:"-"`
}

// SequenceDiff represents changes to a standalone sequence definition.
type SequenceDiff struct {
	// SequenceName is the (optionally schema-qualified) name of the sequence.
	SequenceName string `json:"sequence_name"`

	// Changes maps change types to their old->new value transitions
	// Format: "change_type" -> "old_value -> new_value"
	Changes map[string]string `json:"changes"`

	// Desired is the sequence this change asks the database to hold.
	//
	// An ALTER SEQUENCE emits only the options the change map names, and it
	// reads their VALUES off this: the map records the transition as prose.
	// Carrying the declaration is what lets the planner reach them without
	// being handed the schema (stokaro/ptah#2315).
	//
	// It stays off the wire. The change map is the change; this is the operand.
	Desired schemamodel.Sequence `json:"-"`
}

// ViewDiff represents changes to a view definition.
type ViewDiff struct {
	ViewName string            `json:"view_name"`
	Changes  map[string]string `json:"changes"`

	// FeatureChanges carries owner-defined changes to settings attached to
	// this view, in the order the comparison reported them. Desired carries
	// the settings the view is to have, so a planner that writes the view
	// again writes them with it.
	FeatureChanges []schemaext.ChangeRecord `json:"feature_changes,omitzero"`

	// Desired is the view this change should leave behind, which is what a
	// `CREATE OR REPLACE VIEW` is written from.
	//
	// It is direction-dependent, and that is the whole subtlety. Going UP it is
	// the declaration; coming DOWN it is the view the database had before, so
	// the rollback restores what it is undoing rather than reapplying it. The
	// comparison sets the first and [reverseViewDiffs] rewrites it to the
	// second, so the direction travels with the diff rather than in a separate
	// schema handed to the planner per direction.
	//
	// It is not serialized: the document has always carried a name and a map of
	// what changed, and a consumer reading it is unaffected.
	Desired schemamodel.View `json:"-"`

	// PreviousBody is the view body that is in force before this diff is
	// applied: the database side of a forward comparison, and the post-up side
	// of a reversed one. It is what makes the modification path decidable.
	//
	// PostgreSQL accepts CREATE OR REPLACE VIEW only when the new query yields
	// the old column list with columns appended to the end -- same names, same
	// types, same order. Dropping, renaming or retyping a column is refused at
	// execution time, and a down migration built with CREATE OR REPLACE is
	// therefore un-appliable for every view modification except the one shape
	// the up migration is least likely to have made. A planner that cannot see
	// the prior body cannot tell the legal case from the refused one, so it has
	// to choose between an un-appliable statement and always dropping the view
	// with CASCADE, which takes dependents with it.
	//
	// An empty value means "not known". It does not on its own select a plan:
	// what a planner cannot decide is settled by Rollback below, so a forward
	// plan still attempts the replace -- the engine refuses it if it is illegal,
	// and refusing costs nothing -- while a rollback takes the drop and
	// recreate that always applies.
	PreviousBody string `json:"previous_body,omitempty"`

	// Rollback reports that this entry is being planned in the DOWN direction:
	// the statement rendered for it runs while an operator is undoing a
	// migration.
	//
	// It settles the cases where a planner cannot prove whether the engine
	// accepts an in-place replace, and the two directions want opposite answers
	// there. Going forward, the replace is worth attempting: it keeps dependent
	// objects and the privileges granted on the view, and if the engine refuses
	// it the migration stops with nothing destroyed. A rollback cannot be stopped
	// that way -- it is already running during the incident -- so it takes the
	// drop-and-recreate that always applies, and pays for it by rebuilding what
	// CASCADE removes.
	//
	// It also says that an option Desired leaves out is the state the view had
	// before the forward change, and not an omission. A forward plan refuses to
	// remove a security option the declaration does not state; a rollback that
	// removes one restores the earlier state.
	//
	// Reverse plan builders set it; a forward comparison leaves it false.
	Rollback bool `json:"rollback,omitempty"`

	// PreviousOptions is the options the view holds before this change runs:
	// the database side of a forward comparison, and the options the forward
	// change leaves in a reversed one. A change whose only entry is
	// [OptionsChange] is planned in place, and the statement that makes it
	// resets each option held here that Desired does not state. Where the
	// option decides what the view's reader can see and the entry is not a
	// [ViewDiff.Rollback], a planner that reads it refuses instead.
	//
	// It stays off the wire, as Desired does.
	PreviousOptions []string `json:"-"`

	// PreviousSecurity is the SQL SECURITY mode the view holds before this
	// change runs, on a target whose views have one (MySQL and MariaDB): the
	// database side of a forward comparison, and the mode the forward change
	// declares in a reversed one. Where it is INVOKER, Desired names no mode
	// and the entry is not a [ViewDiff.Rollback], a planner that reads it
	// refuses, because the statement it would write selects DEFINER. Empty
	// means the target has no such mode, or a declaration that names none.
	//
	// It stays off the wire, as Desired does.
	PreviousSecurity string `json:"-"`

	// PreviousOwner is the role that owns the view before this change runs,
	// as the read reported it: the database side of a forward comparison, and
	// the owner the forward change declares in a reversed one. Empty where the
	// read reported none. A reversal gives the view back to it only where the
	// forward entry changes the owner.
	//
	// It stays off the wire, as Desired does.
	PreviousOwner string `json:"-"`

	// PreviousDefiner is the account the view holds as its definer before
	// this change runs, as the read recorded it, on a target whose views have
	// a SQL SECURITY mode: the MySQL family's DEFINER, spelled user@host.
	// Under SQL SECURITY DEFINER the view runs with this account's privileges,
	// and a statement that writes it again without a DEFINER clause makes the
	// account that runs it the definer instead. A planner reads it beside
	// [SchemaDiff.ConnectedAccount]: it refuses a replacement of a view that
	// runs as its definer before and after the change where the two differ or
	// either one is empty, and names this definer in the statement where they
	// agree, so another account that applies the plan keeps it or fails.
	// Empty where the read recorded none.
	//
	// A reversed entry carries the forward entry's definer: the definer of the
	// view the rollback restores, which a rollback that writes the view under
	// SQL SECURITY DEFINER names.
	//
	// It stays off the wire, as Desired does.
	PreviousDefiner string `json:"-"`
}

// OptionsChange is the key a view's or a materialized view's Changes carries
// when the options the declaration states differ from the ones the database
// holds. It is one of the two changes either kind takes in place, without
// touching the definition: ALTER VIEW and ALTER MATERIALIZED VIEW set and
// reset options, and a materialized view keeps its rows.
const OptionsChange = "options"

// OwnerChange is the key a view's or a materialized view's Changes carries
// when the declaration names an owner and the database reports another one,
// or none. It is the other change either kind takes in place: ALTER VIEW and
// ALTER MATERIALIZED VIEW ... OWNER TO give the object to the declared role,
// and it keeps its definition, its rows and its privileges. A declaration that
// names no owner never carries it.
const OwnerChange = "owner"

// TypeColumn is a column of the database whose type is Type, or is built from
// it.
type TypeColumn struct {
	// Type is the subject of the change that creates the type again.
	Type objectidentity.ID
	// Table is the column's table, qualified by its schema as the read
	// qualifies it.
	Table string
	// Column is the column's name.
	Column string
}

// OwnerRef is the owner a read reported for one object.
type OwnerRef struct {
	// Kind is the kind of object, spelled as ALTER spells it: VIEW,
	// MATERIALIZED VIEW, FUNCTION or PROCEDURE.
	Kind string
	// Name is the object's name, qualified by its schema as the read
	// qualifies it.
	Name string
	// Arguments is a routine's argument list as the catalog identifies the
	// overload by it, and empty for every other kind.
	Arguments string
	// Owner is the role that owns the object, as the server stores its name.
	Owner string
	// Withheld reports that the server would refuse to give a routine back to
	// Owner through the connection that read it; see
	// [catalog.Function.OwnerWithheld].
	Withheld bool
}

// inPlaceChange reports whether key is a change a view keeps its definition
// through: its options or its owner.
func inPlaceChange(key string) bool {
	return key == OptionsChange || key == OwnerChange
}

// KeepsDefinition reports whether every change this entry holds is made in
// place, so the view keeps its definition, what depends on it and its
// privileges: its options, its owner, or both. An entry with no change keeps
// it too. The owner of an attached setting changes it in place, unless the
// change reports [schemaext.OwnerReplacement].
func (d ViewDiff) KeepsDefinition() bool {
	if slices.ContainsFunc(d.FeatureChanges, func(change schemaext.ChangeRecord) bool { return schemaext.ReplacesOwner(change.Value) }) {
		return false
	}
	for key := range d.Changes {
		if !inPlaceChange(key) {
			return false
		}
	}
	return true
}

// OptionsOnly reports whether the options change and the definition does
// not, so a planner changes the options in place. An owner change beside them
// is made in place too.
func (d ViewDiff) OptionsOnly() bool {
	_, changed := d.Changes[OptionsChange]
	return changed && d.KeepsDefinition()
}

// ChangesOwner reports whether the declared owner differs from the one the
// database reported.
func (d ViewDiff) ChangesOwner() bool {
	_, changed := d.Changes[OwnerChange]
	return changed
}

// MaterializedViewDiff represents changes to a materialized view definition.
//
// Changes holds the common definition's changes, and any of them but
// [OptionsChange] replaces the view. FeatureChanges holds owner-defined
// changes to settings attached to the view; a view whose only changes are its
// options and attached settings keeps its rows unless one of those settings'
// changes reports [schemaext.OwnerReplacement], in which case it is replaced
// like any other modified view. [MaterializedViewDiff.Replaces] answers which.
type MaterializedViewDiff struct {
	ViewName string            `json:"view_name"`
	Changes  map[string]string `json:"changes"`

	// FeatureChanges carries owner-defined changes to settings attached to
	// this view, in the order the comparison reported them.
	FeatureChanges []schemaext.ChangeRecord `json:"feature_changes,omitzero"`

	// Desired is the materialized view this change asks the database to hold.
	//
	// No engine has an in-place replacement for one that keeps its rows, so a
	// modification [MaterializedViewDiff.Replaces] answers true for is a drop
	// and a create, and the create needs the whole declaration, including the
	// settings attached to it. Carrying it is what lets the planner render the
	// pair without being handed the schema it came out of (stokaro/ptah#2315).
	//
	// It stays off the wire. The change map is the change; this is the operand.
	Desired schemamodel.MaterializedView `json:"-"`

	// PreviousBody is the query the database holds the view with before this
	// change runs: the database side of a forward comparison, and the body the
	// forward change creates in a reversed one.
	//
	// A replacement drops the view while the database still holds this body,
	// and the server refuses to drop a relation another one still reads. So a
	// planner orders the drop by what this body reads, and not by what
	// Desired's body reads: a materialized view whose new body stops reading
	// another changed one still reads it in the database, and has to be
	// dropped before it, and a reference only Desired's body makes does not
	// exist yet when the drop runs.
	//
	// An empty value means not known, and a planner orders the drop by
	// Desired's body instead. It stays off the wire, as Desired does.
	PreviousBody string `json:"-"`

	// PreviousOptions is the storage parameters the view holds before this
	// change runs, on the terms of [ViewDiff.PreviousOptions]. It stays off
	// the wire, as Desired does.
	PreviousOptions []string `json:"-"`

	// PreviousOwner is the role that owns the view before this change runs,
	// on the terms of [ViewDiff.PreviousOwner]. It stays off the wire, as
	// Desired does.
	PreviousOwner string `json:"-"`
}

// Replaces reports whether planning this change drops and recreates the view.
// Every modification does, except one whose only changes are its options and
// its owner, which ALTER MATERIALIZED VIEW sets in place, and attached
// settings their owner applies in place.
func (d MaterializedViewDiff) Replaces() bool {
	for key := range d.Changes {
		if !inPlaceChange(key) {
			return true
		}
	}
	if len(d.FeatureChanges) == 0 {
		return len(d.Changes) == 0
	}
	return slices.ContainsFunc(d.FeatureChanges, func(change schemaext.ChangeRecord) bool {
		return schemaext.ReplacesOwner(change.Value)
	})
}

// ChangesOptions reports whether this change sets or resets the view's
// options, which a planner does in place unless the change
// [MaterializedViewDiff.Replaces] the view.
func (d MaterializedViewDiff) ChangesOptions() bool {
	_, changed := d.Changes[OptionsChange]
	return changed
}

// ChangesOwner reports whether the declared owner differs from the one the
// database reported, which a planner changes in place unless the change
// [MaterializedViewDiff.Replaces] the view.
func (d MaterializedViewDiff) ChangesOwner() bool {
	_, changed := d.Changes[OwnerChange]
	return changed
}

// TriggerRef identifies a trigger by table and trigger name.
type TriggerRef struct {
	TriggerName string `json:"trigger_name"`
	TableName   string `json:"table_name"`

	// Desired is the trigger this entry asks the database to hold.
	//
	// It is populated for an ADDITION, where the planner renders CREATE
	// TRIGGER from it (stokaro/ptah#2315), and empty for a REMOVAL, which is
	// written from the two names above and [TriggerRef.ExecuteFunction].
	//
	// It is the declaration as written, not the copy the comparison folds. That
	// fold -- uppercasing the timing, the event and the FOR EACH clause, and
	// supplying ROW where none was written -- exists to answer "did this
	// change", and carrying it would make the diff the author of the DDL. It is
	// not visible in today's output, because the renderer normalizes the same
	// three the same way; the carry is the faithful one, not a guarantee about
	// the rendered text. [FunctionDiff.Desired] is where the same rule IS
	// visible.
	//
	// It stays off the wire. The names are the reference; this is the operand.
	Desired schemamodel.Trigger `json:"-"`

	// ExecuteFunction is, for a REMOVAL, the function the trigger runs when that
	// function is declared on its own, and empty when it runs the function Ptah
	// generated for it. It means what schemamodel.Trigger.ExecuteFunction
	// means, and schemamodel.Trigger.RunsDeclaredFunction decides it for a
	// trigger read from a database.
	//
	// A PostgreSQL DROP takes the generated function with the trigger and must
	// leave a declared one alone: it may run other triggers, and the schema
	// removes it, if at all, as a function of its own. The two names cannot say
	// which case this is, so the removal carries it (stokaro/ptah#3722).
	//
	// It stays off the wire, like Desired.
	ExecuteFunction string `json:"-"`

	// GeneratedFunction is, for a REMOVAL of a trigger that runs a function
	// Ptah generated, that function as the read names it when that is not the
	// trigger's FunctionName named bare, and empty otherwise. The read names
	// its schema when it is outside the schema the read resolves names in, and
	// the name it was created under, which the table's spelling at the time
	// decided. The DROP FUNCTION that goes with the trigger names it, so it
	// drops the function the trigger ran rather than whichever function of the
	// derived name the session's search path finds first; an empty value
	// leaves the planner to derive the name.
	//
	// It stays off the wire, like Desired.
	GeneratedFunction string `json:"-"`
}

// TriggerDiff represents changes to a trigger definition.
type TriggerDiff struct {
	TriggerName string            `json:"trigger_name"`
	TableName   string            `json:"table_name"`
	Changes     map[string]string `json:"changes"`

	// Desired is the trigger this change asks the database to hold.
	//
	// A modification renders as CREATE OR REPLACE TRIGGER, which needs the whole
	// definition rather than the change map's record of what differs. It carries
	// the declaration as written, for the reason [TriggerRef.Desired] gives, and
	// stays off the wire for the same one.
	Desired schemamodel.Trigger `json:"-"`
}

// TriggerStatusChange is the key [TriggerDiff.Changes] records a change of a
// trigger's status under, from enabled to disabled or back, as
// "ENABLED -> DISABLED".
const TriggerStatusChange = "status"

// StatusOnly reports whether the trigger's status is the one thing that
// differs, so a plan can enable or disable the trigger in place rather than
// create it again.
func (d TriggerDiff) StatusOnly() bool {
	_, status := d.Changes[TriggerStatusChange]
	return status && len(d.Changes) == 1
}

// RLSPolicyRef represents a reference to an RLS policy with its table information.
//
// This structure identifies an RLS policy on both sides of a diff -- policies
// added as well as policies dropped. The table is not decoration: a PostgreSQL
// policy name is scoped to its table, so two tables in one schema may each carry
// a policy called "tenant_isolation", and both CREATE POLICY and DROP POLICY
// need the table to say which one is meant.
//
// # Example Usage
//
//	policyRef := RLSPolicyRef{
//		PolicyName: "user_tenant_isolation",
//		TableName: "users",
//	}
type RLSPolicyRef struct {
	// PolicyName is the name of the RLS policy
	PolicyName string `json:"policy_name"`

	// TableName is the name of the table the policy applies to
	TableName string `json:"table_name"`

	// Desired is the policy this entry asks the database to hold.
	//
	// It is populated for an ADDITION and for a MODIFICATION, both of which
	// render CREATE POLICY from a declaration, and empty for a REMOVAL, which
	// `DROP POLICY name ON table` builds from the two names above.
	//
	// An added or modified entry that carries none is refused rather than
	// skipped. The planner's only alternative is to emit no statement, and a
	// plan that silently drops an access-control operation reports success
	// while leaving the database unprotected (stokaro/ptah#1311).
	//
	// It stays off the wire. The names are the reference; this is the operand.
	Desired schemamodel.RLSPolicy `json:"-"`
}

// RLSPolicyDiff represents changes to Row-Level Security policy definitions.
//
// This structure captures modifications to RLS policies, including changes to
// policy expressions, target roles, and policy types. RLS policy modifications
// typically require dropping and recreating the policy in PostgreSQL.
//
// # Policy Change Types
//
// Common policy changes include:
//   - **PolicyFor**: Changes to policy type (SELECT, INSERT, UPDATE, DELETE, ALL)
//   - **ToRoles**: Changes to target database roles
//   - **UsingExpression**: Changes to USING clause expression
//   - **WithCheckExpression**: Changes to WITH CHECK clause expression
//
// # Example Usage
//
//	policyDiff := RLSPolicyDiff{
//		PolicyName: "user_tenant_isolation",
//		TableName: "users",
//		Changes: map[string]string{
//			"using_expression": "tenant_id = current_user_id() -> tenant_id = get_current_tenant_id()",
//			"to_roles": "app_user -> app_user,admin_user",
//		},
//	}
type RLSPolicyDiff struct {
	// PolicyName is the name of the RLS policy being modified
	PolicyName string `json:"policy_name"`

	// TableName is the name of the table the policy applies to
	TableName string `json:"table_name"`

	// Changes maps change types to their old->new value transitions
	// Format: "change_type" -> "old_value -> new_value"
	Changes map[string]string `json:"changes"`

	// Desired is the policy this entry asks the database to hold.
	//
	// It is populated for an ADDITION and for a MODIFICATION, both of which
	// render CREATE POLICY from a declaration, and empty for a REMOVAL, which
	// `DROP POLICY name ON table` builds from the two names above.
	//
	// An added or modified entry that carries none is refused rather than
	// skipped. The planner's only alternative is to emit no statement, and a
	// plan that silently drops an access-control operation reports success
	// while leaving the database unprotected (stokaro/ptah#1311).
	//
	// It stays off the wire. The names are the reference; this is the operand.
	Desired schemamodel.RLSPolicy `json:"-"`
}

// RoleDiff represents changes to PostgreSQL role definitions.
//
// This structure captures modifications to role definitions, including changes
// to role attributes such as login capabilities, passwords, privileges, and other
// role properties. Role modifications typically require ALTER ROLE statements in PostgreSQL.
//
// # Role Change Types
//
// Common role changes include:
//   - **Login**: Changes to login capability (true -> false or false -> true)
//   - **Password**: Changes to role password (encrypted)
//   - **Superuser**: Changes to superuser status (true -> false or false -> true)
//   - **CreateDB**: Changes to database creation capability
//   - **CreateRole**: Changes to role creation capability
//   - **Inherit**: Changes to privilege inheritance
//   - **Replication**: Changes to replication capability
//
// # Example Usage
//
//	roleDiff := RoleDiff{
//		RoleName: "app_user",
//		Changes: map[string]string{
//			"login": "false -> true",
//			"password": "old_encrypted_password -> new_encrypted_password",
//			"createdb": "false -> true",
//		},
//	}
type RoleDiff struct {
	// RoleName is the name of the role being modified
	RoleName string `json:"role_name"`

	// Changes maps change types to their old->new value transitions
	// Format: "change_type" -> "old_value -> new_value"
	Changes map[string]string `json:"changes"`

	// Desired is the role this change asks the database to hold.
	//
	// One entry needs it: a password change records only that one is required,
	// because a comparison cannot read the value it is changing to out of the
	// database. The value comes from the declaration, and carrying the role is
	// what lets the planner reach it without being handed the schema
	// (stokaro/ptah#2315).
	//
	// It stays off the wire, and here that is more than tidiness: this field
	// holds a password.
	Desired schemamodel.Role `json:"-"`
}

// TableCreation is a table a diff creates, together with everything CREATE
// TABLE renders from.
//
// A schema's lists are keyed by the Go struct rather than owned by the table --
// `Database.Fields` holds every column of every table -- so rendering one table
// from a schema means filtering it. That filtering happens once, where the
// schema is already in hand, and its result travels here with the change.
type TableCreation struct {
	// OwnedObjects captures the named feature children declared on this table.
	// The PostgreSQL-family planner hands them to their owners, which create
	// them in steps of their own (a create-table parent request); a target
	// whose CREATE TABLE writes its children carries them with the table. A
	// declared child the database already holds, kept from a table of the
	// same name that was dropped, is left out: its change in
	// [SchemaDiff.FeatureChanges] alters it.
	OwnedObjects schemaext.Objects
	// FeatureCoverage preserves the source claims used to capture the children.
	FeatureCoverage schemaext.Coverage
	// Name is the spelling the diff carries for this table, which is the one a
	// plan and a report name it by. It is not derived from Table: the
	// comparison qualifies a name per dialect, and MySQL's answer differs from
	// PostgreSQL's for the same declaration.
	Name string

	// Table is the declaration itself.
	Table schemamodel.Table

	// Fields are this table's columns, embedded fields already resolved into
	// them. The renderer still filters by struct name, so a list holding only
	// this table's columns renders exactly what the whole list did.
	Fields []schemamodel.Field

	// Enums are the enumerated types this table's columns name. A column
	// declared with one renders as that type rather than as its Go spelling,
	// and the renderer resolves it through this list.
	Enums []schemamodel.Enum

	// SelfReferencingForeignKeys are the foreign keys this table declares
	// against itself.
	//
	// They live in a map keyed by qualified table name on the declaration, so
	// they are a property of this table and travel with it. They are planned
	// separately from a column's own reference because a self-reference cannot
	// be part of the CREATE that makes the table (stokaro/ptah#2315).
	SelfReferencingForeignKeys []schemamodel.SelfReferencingFK

	// Constraints are the table-level constraints this table owns.
	//
	// A target that can ALTER a constraint into place plans each one as its own
	// addition and never reads this. SQLite cannot -- it has no
	// ADD CONSTRAINT, so a constraint that is not inside the CREATE has no
	// second chance -- and it read them off the declaration handed to the
	// planner instead (stokaro/ptah#2315).
	Constraints []schemamodel.Constraint

	// DependsOn are the tables this one is declared to come after, from the
	// document's own dependency map.
	//
	// It is here because a creation that renders without the schema but cannot
	// be ORDERED without it has moved half a dependency. The other two sources
	// of the ordering graph already travel: a column's foreign reference is in
	// Fields, and a relation-mode embedding is folded into Fields before it
	// gets there. This map is the third, and nothing derives it from a
	// declaration -- an author writes it down.
	DependsOn []string
}

// UserTypeVocabulary is the declaration's type vocabulary: every user type a
// column may name.
//
// It rides on the diff once rather than on each entry, because it is not a
// property of any one change. A column may name a domain nothing in this diff
// touches, so no per-entry operand reproduces it -- and a renderer resolving
// `positive_int` to `app.positive_int` has to know the domain exists at all
// (stokaro/ptah#2315).
//
// It is the lists [schemaprep.QualifyDeclaredUserTypes] reads, and no more:
// what a caller must supply is exactly what the qualification consults.
// Defined holds the types feature owners' objects define.
type UserTypeVocabulary struct {
	Enums   []schemamodel.Enum
	Defined []schemaext.DefinedType
}

// UserTypeVocabularyOf reads the vocabulary off a declaration.
//
// A comparison fills it in; a caller building a diff by hand has to, and this is
// the one line that does it. A diff without it renders a user-typed column as
// the bare name the author wrote, which is correct for a declaration whose types
// live in the connection's default schema and wrong for one whose do not.
func UserTypeVocabularyOf(desired *schemamodel.Database) UserTypeVocabulary {
	if desired == nil {
		return UserTypeVocabulary{}
	}
	// Each list is nil when it holds nothing, never an empty slice. Two readers
	// of the same document disagree about that -- one finalizes every list and
	// one leaves the absent ones nil -- and a vocabulary that kept the
	// difference would make two diffs of one schema compare unequal for a
	// reason neither document states.
	return UserTypeVocabulary{
		Enums:   nilWhenEmpty(desired.Enums),
		Defined: schemaext.DefinedTypes(desired.FeatureObjects),
	}
}

// ViewLikeVocabulary is the declared view-like objects a planner resolves a
// cascade against: the views and the materialized views.
//
// The two travel together because every reader of them reads both. A DROP
// cascades to whichever kind selects from what it dropped, and the plan that
// puts them back has to know which kind each was.
type ViewLikeVocabulary struct {
	// Views are the declared views.
	Views []schemamodel.View
	// MaterializedViews are the declared materialized views.
	MaterializedViews []schemamodel.MaterializedView
}

// ForeignKeyDeclaration is one foreign key a schema holds, in the shape a
// planner needs to drop it and put it back unchanged.
//
// It carries the reference flat rather than as an [ast.ForeignKeyRef], for two
// reasons. The AST node is named per use -- the planner writes the constraint
// name into it -- so a carried pointer would be one value several statements
// mutate in turn. And [ConstraintAdditionInfo] already spells a reference this
// way, so the two shapes a planner reads a foreign key from agree.
type ForeignKeyDeclaration struct {
	// TableName is the host, qualified as the ALTER TABLE statement spells it.
	TableName string
	// Name is the constraint name, either declared or derived by the same
	// convention the creation path and the comparison's synthesis use.
	Name string
	// Columns are the referencing columns, in declaration order.
	Columns []string
	// ForeignTable is the referenced relation.
	ForeignTable string
	// ForeignColumn and ForeignColumns are the referenced columns, single and
	// composite; a reference carries one spelling or the other.
	ForeignColumn  string
	ForeignColumns []string
	// OnDelete and OnUpdate are the referential actions, empty when the
	// declaration states none.
	OnDelete string
	OnUpdate string
	// Match is the MATCH type, empty for MATCH SIMPLE. A key rebuilt around
	// a change to one of its columns keeps it (stokaro/ptah#3853), and keeps
	// its deferral and its enforcement with it.
	Match string
	// Deferrable, Initially and NotEnforced preserve how the rebuilt foreign
	// key is checked by the target.
	Deferrable  bool
	Initially   string
	NotEnforced bool
}

// ForeignKeyDeclarationsOf enumerates every foreign key db declares, from all
// three places one can be written: a field's foreign= reference, the
// self-referencing map a document builds, and a table-level FOREIGN KEY
// constraint.
//
// A nil database answers nil rather than an empty slice, so a diff built
// without a declaration carries the same absence it started with.
func ForeignKeyDeclarationsOf(db *schemamodel.Database) []ForeignKeyDeclaration {
	if db == nil {
		return nil
	}
	tableByStructName := make(map[string]schemamodel.Table, len(db.Tables))
	tableByQualifiedName := make(map[string]schemamodel.Table, len(db.Tables))
	for _, table := range db.Tables {
		tableByStructName[table.StructName] = table
		tableByQualifiedName[table.QualifiedName()] = table
	}

	var declarations []ForeignKeyDeclaration
	declarations = appendFieldForeignKeys(declarations, db, tableByStructName)
	declarations = appendSelfReferencingForeignKeys(declarations, db, tableByQualifiedName)
	declarations = appendTableForeignKeys(declarations, db)
	return declarations
}

// appendFieldForeignKeys resolves each field-level foreign key to its owning
// table.
//
// The host is the QUALIFIED table name, matching the MODIFY statement and the
// constraint comparator, while the conventional constraint name derives from
// the BARE one, matching what the creation path and the comparison's synthesis
// both spell. The two are different strings for a table in a named schema, and
// using either for both ends produces a key nothing else in the pipeline
// recognizes.
func appendFieldForeignKeys(
	declarations []ForeignKeyDeclaration,
	db *schemamodel.Database,
	tableByStructName map[string]schemamodel.Table,
) []ForeignKeyDeclaration {
	for _, field := range db.Fields {
		table, belongsToTable := tableByStructName[field.StructName]
		if field.Foreign == "" || !belongsToTable {
			continue
		}
		reference := schemaprep.ParseForeignKeyReference(field.Foreign)
		if reference == nil {
			continue
		}
		declarations = append(declarations, ForeignKeyDeclaration{
			TableName:      table.QualifiedName(),
			Name:           declaredForeignKeyName(field.ForeignKeyName, table.Name, field.Name),
			Columns:        []string{field.Name},
			ForeignTable:   reference.Table,
			ForeignColumn:  reference.Column,
			ForeignColumns: append([]string(nil), reference.Columns...),
			OnDelete:       field.OnDelete,
			OnUpdate:       field.OnUpdate,
			Match:          field.ForeignKeyMatch,
			Deferrable:     field.Deferrable,
			Initially:      field.Initially,
			NotEnforced:    field.ForeignKeyNotEnforced,
		})
	}
	return declarations
}

// appendSelfReferencingForeignKeys walks the map a document builds for the
// keys a table points at itself with.
//
// The map is keyed by the qualified table name, which may name a table the
// declaration does not hold -- so the bare spelling falls back to the parsed
// reference rather than to the whole key, which would put a schema prefix into
// a derived constraint name.
func appendSelfReferencingForeignKeys(
	declarations []ForeignKeyDeclaration,
	db *schemamodel.Database,
	tableByQualifiedName map[string]schemamodel.Table,
) []ForeignKeyDeclaration {
	for _, tableName := range slices.Sorted(maps.Keys(db.SelfReferencingForeignKeys)) {
		qualified, bare := tableName, tableName
		if table, ok := tableByQualifiedName[tableName]; ok {
			qualified, bare = table.QualifiedName(), table.Name
		} else if reference, ok := tableref.Parse(tableName); ok {
			bare = reference.Name
		}
		for _, foreignKey := range db.SelfReferencingForeignKeys[tableName] {
			reference := schemaprep.ParseForeignKeyReference(foreignKey.Foreign)
			if reference == nil {
				continue
			}
			declarations = append(declarations, ForeignKeyDeclaration{
				TableName:      qualified,
				Name:           declaredForeignKeyName(foreignKey.ForeignKeyName, bare, foreignKey.FieldName),
				Columns:        []string{foreignKey.FieldName},
				ForeignTable:   reference.Table,
				ForeignColumn:  reference.Column,
				ForeignColumns: append([]string(nil), reference.Columns...),
				OnDelete:       foreignKey.OnDelete,
				OnUpdate:       foreignKey.OnUpdate,
				Match:          foreignKey.Match,
				Deferrable:     foreignKey.Deferrable,
				Initially:      foreignKey.Initially,
				NotEnforced:    foreignKey.NotEnforced,
			})
		}
	}
	return declarations
}

func appendTableForeignKeys(declarations []ForeignKeyDeclaration, db *schemamodel.Database) []ForeignKeyDeclaration {
	for _, constraint := range db.Constraints {
		if !strings.EqualFold(constraint.Type, "FOREIGN KEY") {
			continue
		}
		declarations = append(declarations, ForeignKeyDeclaration{
			TableName:      constraint.Table,
			Name:           constraint.Name,
			Columns:        append([]string(nil), constraint.Columns...),
			ForeignTable:   constraint.ForeignTable,
			ForeignColumn:  constraint.ForeignColumn,
			ForeignColumns: append([]string(nil), constraint.ForeignColumns...),
			OnDelete:       constraint.OnDelete,
			OnUpdate:       constraint.OnUpdate,
			Match:          constraint.Match,
			Deferrable:     constraint.Deferrable,
			Initially:      constraint.Initially,
			NotEnforced:    constraint.NotEnforced,
		})
	}
	return declarations
}

// declaredForeignKeyName prefers the name the author wrote and falls back to
// the convention the rest of the pipeline derives.
func declaredForeignKeyName(declared, tableName, columnName string) string {
	if declared != "" {
		return declared
	}
	return schemaprep.GenerateForeignKeyName(tableName, columnName)
}

// ConstraintHostDeclarationsOf assembles the declaration of every table the
// given constraint changes name.
//
// It carries a superset of what any one planner rebuilds: a host whose table
// is rebuilt for some other reason already has its declaration on the
// modification, and one whose table is being created needs none. Over-carrying
// is inert -- the planner looks up by name -- and the alternative is
// reproducing a planner's rebuild rule here, where a divergence would show up
// as a table rebuilt from nothing.
//
// A host the declaration does not hold contributes nothing, which is the same
// answer the lookup it replaces gave.
func ConstraintHostDeclarationsOf(
	db *schemamodel.Database,
	additions []ConstraintAdditionInfo,
	removals []ConstraintRemovalInfo,
	semantics identifier.Semantics,
) []schemacapture.TableDeclaration {
	if db == nil {
		return nil
	}
	hosts := make([]string, 0, len(additions)+len(removals))
	for _, addition := range additions {
		hosts = append(hosts, addition.TableName)
	}
	for _, removal := range removals {
		hosts = append(hosts, removal.TableName)
	}
	// Deduped by IDENTITY rather than by string: a modified constraint arrives
	// as an addition spelled the way the declaration wrote its table and a
	// removal spelled the way the catalog reports it, so `widget` and
	// `main.widget` are one table and two strings. Sorted so the carry does not
	// depend on the order the comparators ran in.
	slices.Sort(hosts)
	declarations := make([]schemacapture.TableDeclaration, 0, len(hosts))
	seen := make(map[string]struct{}, len(hosts))
	for _, host := range hosts {
		if host == "" {
			continue
		}
		key := semantics.QualifiedTableIdentityKey(host)
		if _, done := seen[key]; done {
			continue
		}
		seen[key] = struct{}{}
		table := objectlookup.Qualified(db.Tables, host, semantics)
		if table == nil {
			continue
		}
		declarations = append(declarations, schemacapture.DeclareTable(db, *table, semantics))
	}
	if len(declarations) == 0 {
		return nil
	}
	return declarations
}

// FunctionOrdering is what putting a set of functions in creation order needs
// beyond the functions themselves.
//
// The two halves answer different questions and neither implies the other.
// Dependencies says which CREATE must come first. Order says how to break a
// tie, and it is the order the author wrote, which is what keeps a plan
// reading like the document it came from rather than like a map walk.
type FunctionOrdering struct {
	// Order is every declared function name, in declaration order.
	Order []string
	// Dependencies maps a function name to the functions its body calls.
	Dependencies map[string][]string
}

// FunctionOrderingOf reads the ordering inputs off a schema.
//
// The dependency map is one [schemamodel.Finalize] fills, so a declaration
// assembled in memory and never finalized carries none -- and answers with the
// author's order alone, which is the same answer the sort gives for a document
// whose functions call nothing.
func FunctionOrderingOf(db *schemamodel.Database) FunctionOrdering {
	if db == nil {
		return FunctionOrdering{}
	}
	ordering := FunctionOrdering{Dependencies: db.FunctionDependencies}
	seen := make(map[string]struct{}, len(db.Functions))
	for _, function := range db.Functions {
		if _, already := seen[function.Name]; already {
			continue
		}
		seen[function.Name] = struct{}{}
		ordering.Order = append(ordering.Order, function.Name)
	}
	return ordering
}

// String names the index and the relation it belongs to, in that order.
//
// A report describes an element by its string fields, and this one keeps its
// object inside a nested declaration -- so without this it would be reported by
// its table alone, with no index name (stokaro/ptah#2315).
func (c IndexChange) String() string {
	if c.TableName == "" {
		return c.Index.Name
	}
	return c.Index.Name + " " + c.TableName
}

// IndexChanges is a set of index additions, carrying each one's declaration
// and not only its name.
//
// An index addition spelled as an [IndexRef] -- a name and a table, with the
// definition left in the declaration for a planner to look up -- makes the
// planner need the whole document to render one CREATE INDEX, which is the
// shape stokaro/ptah#2315 exists to retire, and the reason a resolver wants a
// schema-wide vocabulary at all.
//
// The JSON is the same either way: `indexes_added` is an array of references,
// and [IndexChanges.Refs] is what it marshals as.
type IndexChanges []IndexChange

// MarshalJSON renders the references, which is what this key has always been.
func (c IndexChanges) MarshalJSON() ([]byte, error) {
	if c == nil {
		return []byte("null"), nil
	}
	return json.Marshal(c.Refs())
}

// IndexAdditionsFor builds the additions for the named indexes, reading each
// one's declaration out of desired.
//
// It is the index counterpart of [TableCreationsFor]: what a caller assembling
// a diff by hand needs, so that stating which indexes are added does not also
// mean restating what they are. A reference the declaration does not hold is
// skipped, because there is nothing to create.
func IndexAdditionsFor(desired *schemamodel.Database, refs ...IndexRef) IndexChanges {
	if desired == nil || len(refs) == 0 {
		return nil
	}
	declared := IndexDeclarationsOf(desired)
	changes := make(IndexChanges, 0, len(refs))
	for _, ref := range refs {
		for _, declaration := range declared {
			if declaration.Index.Name != ref.Name {
				continue
			}
			if ref.TableName != "" && declaration.TableName != ref.TableName {
				continue
			}
			changes = append(changes, declaration)
			break
		}
	}
	return changes
}

// IndexChangesFromRefs builds additions that carry identity and nothing else.
//
// It is for a caller that ADDRESSES an index rather than renders one: a
// reference is all an identity check, an ordering or a pairing needs, and a
// rollback restoring an index the pre-change schema no longer describes has
// nothing better to carry. A plan built from these renders what a bare
// reference always rendered (stokaro/ptah#2315).
func IndexChangesFromRefs(refs ...IndexRef) IndexChanges {
	if len(refs) == 0 {
		return nil
	}
	changes := make(IndexChanges, 0, len(refs))
	for _, ref := range refs {
		changes = append(changes, IndexChange{
			Index:     schemamodel.Index{Name: ref.Name},
			TableName: ref.TableName,
		})
	}
	return changes
}

// Refs is the identity of each change: what a lookup key, an ordering and a
// removal are written from.
func (c IndexChanges) Refs() []IndexRef {
	if c == nil {
		return nil
	}
	refs := make([]IndexRef, 0, len(c))
	for _, change := range c {
		refs = append(refs, IndexRef{Name: change.Index.Name, TableName: change.TableName})
	}
	return refs
}

// IndexChange is one index and the relation it belongs to.
//
// The pair is the point. An index carries its own definition, and the owner is
// derived: [schemamodel.ResolveIndexOwners] reads it from the index's `table=`,
// from the struct the index was declared on, or from a materialized view --
// PostgreSQL indexes those, and a UNIQUE index on one is what
// REFRESH MATERIALIZED VIEW CONCURRENTLY requires.
type IndexChange struct {
	// Index is the declaration.
	Index schemamodel.Index
	// TableName is the relation it belongs to, resolved.
	TableName string
	// Replaces names what this addition takes over from on its table: indexes
	// [SchemaDiff.IndexesRemoved] lists, and UNIQUE constraints
	// [SchemaDiff.ConstraintsRemoved] lists, each of which is an index of its name on
	// a server that fills this. The server may drop an index it built for a foreign
	// key by itself once the addition covers the key, and it refuses the removal
	// ahead of the addition, so a planner writes each removal in the statement of an
	// addition that takes over from it.
	//
	// Every addition the server would drop such an index for names it: an index, a
	// UNIQUE or PRIMARY KEY ([ConstraintAdditionInfo.Replaces]), the own UNIQUE a
	// column gains ([ColumnDiff.Replaces]). The first of their statements a plan
	// writes drops it, and the later ones leave it out, as the index is gone by
	// then. [SchemaDiff.IndexesTakenOver] keys what all of them take over.
	Replaces []IndexRef
	// Note says why the plan adds an index the declaration does not hold, for a
	// planner to write as a comment above the statement that adds it. It is
	// empty for a declared index, and for an addition whose reason the
	// declaration shows.
	Note string
}

// IndexDeclarationsOf pairs every declared index with its resolved owner.
//
// The order is the declaration's, because a refusal about a conflicting or
// unresolvable index names its POSITION, and a position that moved between two
// runs over one document is one nobody can act on.
func IndexDeclarationsOf(db *schemamodel.Database) IndexChanges {
	if db == nil || len(db.Indexes) == 0 {
		return nil
	}
	owners := db.IndexOwners()
	declarations := make(IndexChanges, 0, len(db.Indexes))
	for position, index := range db.Indexes {
		declarations = append(declarations, IndexChange{Index: index.Clone(), TableName: owners[position]})
	}
	return declarations
}

// ViewLikeVocabularyOf reads the view-like vocabulary out of a declaration.
//
// Each list is nil when it holds nothing, for the reason
// [UserTypeVocabularyOf] gives: two readers of one document disagree about
// empty versus nil, and a vocabulary that kept the difference would make two
// diffs of one schema compare unequal for a reason neither document states.
func ViewLikeVocabularyOf(desired *schemamodel.Database) ViewLikeVocabulary {
	if desired == nil {
		return ViewLikeVocabulary{}
	}
	return ViewLikeVocabulary{
		Views:             nilWhenEmpty(desired.Views),
		MaterializedViews: nilWhenEmpty(desired.MaterializedViews),
	}
}

// nilWhenEmpty answers nil for a list that holds nothing, whatever shape the
// caller's emptiness took.
func nilWhenEmpty[T any](values []T) []T {
	if len(values) == 0 {
		return nil
	}
	return values
}

// declared is the vocabulary in the shape the qualifier reads it, and is the
// whole of what this hands over: the lists, and no schema description built
// around them.
func (v UserTypeVocabulary) declared() schemaprep.DeclaredUserTypes {
	return schemaprep.DeclaredUserTypes{
		Enums:   v.Enums,
		Defined: v.Defined,
	}
}

// TableCreationFor assembles what a planner needs to create one declared table.
//
// It is the one place the assembly lives, so a caller building a diff by hand
// gets the same bundle a comparison produces. The three parts each answer a
// question the flat declaration cannot: which columns are this table's, which
// of them exist only after an embedded field is folded in, and which enums
// their types name.
//
// name is the spelling the diff carries, which the caller decides: a comparison
// qualifies it per dialect, and this function has no dialect to do that with.
func TableCreationFor(desired *schemamodel.Database, table schemamodel.Table, name string, semantics identifier.Semantics) TableCreation {
	parent := objectidentity.NewBuilder(semantics).TableParts(table.Schema, table.Name)
	creation := TableCreation{Name: name, Table: table.Clone()}
	if desired == nil {
		return creation
	}
	creation.OwnedObjects = desired.FeatureObjects.ForParent(parent)
	creation.FeatureCoverage = desired.FeatureCoverage.ForParent(parent)
	owned := schemacapture.FieldsFor(desired, table)
	for i := range owned {
		owned[i] = owned[i].Clone()
	}
	creation.Fields = owned
	creation.Enums = schemacapture.EnumsFor(owned, desired.Enums)
	for i := range creation.Enums {
		creation.Enums[i] = creation.Enums[i].Clone()
	}
	// Derived rather than read out of desired.Dependencies, because that map is
	// filled by [schemamodel.Finalize] and a declaration assembled in memory has
	// not necessarily been through it. The carry's promise is that everything the
	// planner needs travels with the creation; a carry that is complete only when
	// the caller remembered to finalize is the same trap in a new place, and it
	// fails as a table created before the one it references rather than as an
	// error. [deporder.GeneratedTableDependencies] unions the declared map with
	// the three kinds of edge a declaration expresses -- a field's `foreign=`, a
	// relation-mode embedded field, and a table-level FOREIGN KEY constraint --
	// so it is correct for a finalized declaration and for one built by hand.
	creation.DependsOn = deporder.GeneratedTableDependencies(desired)[table.QualifiedName()]
	// Derived for the same reason DependsOn is, and it was read out of the map
	// while the sentence above said not to. A self-reference produces no
	// dependency edge -- a table cannot be created after itself -- so it
	// travels separately, and reading the map alone made it depend on
	// [schemamodel.Finalize] having run. An unfinalized declaration has an
	// empty map, and an empty map is indistinguishable from a table with no
	// self-reference: the table was created, the plan reported success, and the
	// constraint was not there (stokaro/ptah#2471).
	creation.SelfReferencingForeignKeys =
		deporder.GeneratedSelfReferencingForeignKeys(desired)[table.QualifiedName()]
	// A target that cannot ALTER a constraint into place has to render them
	// inside the CREATE, so they belong to the creation the way its columns do.
	// SQLite is that target: it has no ADD CONSTRAINT at all, and read the
	// declaration for them (stokaro/ptah#2315).
	creation.Constraints = schemacapture.ConstraintsFor(desired.Constraints, table)
	return creation
}

// TableCreationsFor assembles the creations for the named tables.
//
// It is the form a caller building a diff by hand wants: the names are what
// such a caller has, and the bundle each one needs is derived here rather than
// spelled out. A name that no declared table answers to is skipped, because a
// diff naming a table the schema does not declare has nothing to create.
//
// It assembles from the declaration exactly as given. A declaration whose
// foreign keys name themselves only by default needs
// [schemaprep.AssignDefaultForeignKeyNames] run over it first: that derivation
// reads the whole document -- it truncates an over-long name to a hashed one
// and avoids colliding with an explicit name used anywhere -- so it cannot be
// done per table, and a comparison does it before it assembles these.
//
// A name matches a table's qualified spelling or its bare one, which is the
// same latitude a diff's own names are read with -- `orders` and
// `public.orders` are one table on the engines that resolve an unqualified name
// through a search path.
//
// That latitude is also its limit. A table literally NAMED `tenant.data` and a
// table `data` in schema `tenant` answer to the same string, and this takes the
// first declared one; a caller holding two such tables has to say which it
// means, with [TableCreationFor].
func TableCreationsFor(desired *schemamodel.Database, semantics identifier.Semantics, names ...string) TableChanges {
	if desired == nil || len(names) == 0 {
		return nil
	}
	creations := make(TableChanges, 0, len(names))
	for _, name := range names {
		for _, table := range desired.Tables {
			if table.QualifiedName() != name && table.Name != name {
				continue
			}
			creations = append(creations, TableCreationFor(desired, table, name, semantics))
			break
		}
	}
	return creations
}

// TableChanges is a list of tables a diff creates.
type TableChanges []TableCreation

// InDependencyOrder returns these creations ordered so that a table comes after
// everything it references.
//
// The rules are the ones the whole desired schema is ordered by, applied to the
// declaration these creations describe. Every input they read travels with a
// creation, which is what lets a planner order what it is about to create
// without being handed the schema it came out of (stokaro/ptah#2315).
//
// The edges are the ones the declaration finalized -- a field's `foreign=`, a
// relation-mode embedded field, and a table-level FOREIGN KEY constraint all
// reach [ptah.run/core/schemamodel.Database.Dependencies] before a
// creation is assembled -- so ordering reads one list per creation rather than
// re-deriving three kinds of edge from a schema.
//
// Both the node and the edge are the table's qualified name from the
// DECLARATION, never the creation's Name, which is the spelling the COMPARISON
// produced and is qualified per dialect. The two are different strings for the
// same table on the dialects that rewrite a schema qualifier, and an edge names
// the declaration's spelling.
//
// An edge to a table this diff is not creating is skipped rather than ordered
// against: the referenced table already exists, so nothing here has to come
// after it.
func (t TableChanges) InDependencyOrder() TableChanges {
	if len(t) == 0 {
		return nil
	}
	keys := make([]string, 0, len(t))
	byKey := make(map[string]TableCreation, len(t))
	edges := make(map[string][]string, len(t))
	for _, creation := range t {
		// A creation naming no declared table carries nothing to render, which
		// is what a diff that names a table the declaration does not have
		// assembles to. Ordering is the last step before rendering on every
		// planner, so it is where such an entry stops.
		if creation.Table.Name == "" {
			continue
		}
		key := creation.Table.QualifiedName()
		if _, seen := byKey[key]; seen {
			continue
		}
		keys = append(keys, key)
		byKey[key] = creation
		edges[key] = creation.DependsOn
	}

	ordered := make(TableChanges, 0, len(byKey))
	for _, key := range deporder.StableTopologicalSort(keys, edges) {
		ordered = append(ordered, byKey[key])
	}
	return ordered
}

// Qualified returns these creations with every column type resolved to the
// user type it names, where the vocabulary declares one.
//
// A column carries a type NAME and the declaration carries the schema that type
// lives in, so `positive_int` renders as `app.positive_int` only once the two
// are put together. That is a render step and it stays one: the comparison
// compares a domain column structurally, by the identity the catalog reports,
// and must not be made to normalize a spelling to do it.
//
// A creation keeps its columns as written until this runs, so a caller that
// wants the declaration rather than the rendering has it.
func (t TableChanges) Qualified(vocabulary UserTypeVocabulary, dialect string) TableChanges {
	if len(t) == 0 {
		return nil
	}
	qualified := make(TableChanges, 0, len(t))
	for _, creation := range t {
		creation.Fields = schemaprep.QualifyFieldUserTypes(creation.Fields, vocabulary.declared(), dialect)
		qualified = append(qualified, creation)
	}
	return qualified
}

// MarshalJSON writes the table names alone, the shape `tables_added` has always
// had.
func (t TableChanges) MarshalJSON() ([]byte, error) {
	if t == nil {
		return []byte("null"), nil
	}
	return json.Marshal(t.Names())
}

// Names is the table names this change applies to, in the spelling the
// comparison produced.
func (t TableChanges) Names() []string {
	if t == nil {
		return nil
	}
	names := make([]string, 0, len(t))
	for _, creation := range t {
		names = append(names, creation.Name)
	}
	return names
}

// RLSEnabledTableChanges is a list of row-level-security enablements a diff
// adds or removes.
//
// It carries the declaration and not the table name alone, because a planner
// renders more than the name on the targets that have more -- a declared
// comment, for one. A name would send it looking for the declaration in a
// schema handed over beside the diff, and plan nothing for an enablement it
// failed to find.
type RLSEnabledTableChanges []schemamodel.RLSEnabledTable

// MarshalJSON writes the table names alone, the shape
// `rls_enabled_tables_added` and `rls_enabled_tables_removed` have always had.
func (r RLSEnabledTableChanges) MarshalJSON() ([]byte, error) {
	if r == nil {
		return []byte("null"), nil
	}
	return json.Marshal(r.Names())
}

// Names is the table names this change applies to.
//
// A REMOVED entry carries nothing else: the enablement is one the database
// reports and no declaration describes, so the name is all there is to carry.
func (r RLSEnabledTableChanges) Names() []string {
	if r == nil {
		return nil
	}
	names := make([]string, 0, len(r))
	for _, table := range r {
		names = append(names, table.Table)
	}
	return names
}

// RLSForceChanges is a list of FORCE ROW LEVEL SECURITY changes a diff makes.
//
// FORCE subjects a table's owner to its policies. It is a flag of its own,
// independent of enablement, so a table can keep row-level security on while
// the owner starts or stops being bound by it. Each entry is the declaration,
// whose Forced is the state to reach.
type RLSForceChanges []schemamodel.RLSEnabledTable

// rlsForceChangeJSON is how one entry is written: the table and the state it
// reaches, since the name alone would not say which way the flag moves.
type rlsForceChangeJSON struct {
	Table string `json:"table"`
	Force bool   `json:"force"`
}

// MarshalJSON writes each change as its table and the FORCE state it reaches.
func (r RLSForceChanges) MarshalJSON() ([]byte, error) {
	if r == nil {
		return []byte("null"), nil
	}
	out := make([]rlsForceChangeJSON, 0, len(r))
	for _, change := range r {
		out = append(out, rlsForceChangeJSON{Table: change.Table, Force: change.Forced})
	}
	return json.Marshal(out)
}

// Names is the table names this change applies to.
func (r RLSForceChanges) Names() []string {
	if r == nil {
		return nil
	}
	names := make([]string, 0, len(r))
	for _, table := range r {
		names = append(names, table.Table)
	}
	return names
}

// RLSPolicyConflict records two declared row-level security policies that
// resolve to one identity under the target's identifier rules.
//
// A comparison keys declarations by that identity to pair them with what the
// database reports, so a colliding pair is reduced to one entry and the plan
// would depend on which one the map happened to keep. Recording the pair is
// what lets the planner refuse instead: by the time the diff exists the two
// declarations are already one entry, so nothing downstream could otherwise see
// that there were two (stokaro/ptah#2440).
//
// Both sides keep the spelling their declaration supplied, because the refusal
// names them and the author has to recognize what they wrote.
type RLSPolicyConflict struct {
	// First is the declaration the comparison met first.
	First schemamodel.RLSPolicy

	// Second is the one that resolved to the same identity.
	Second schemamodel.RLSPolicy
}

// RoleMembershipRef is one membership of a role in another: Member holds
// every privilege Role holds. On YDB, Role is a group and Member a user or a
// group, and the statement is `ALTER GROUP role ADD USER member`.
//
// A comparison removes a membership only when the schema declares both roles.
// A cluster adds every new YDB user to its all-users group, USERS on a default
// cluster, and removing that membership takes the user's right to connect, so
// a membership in a group the schema does not declare is added when declared
// and otherwise left as the server holds it.
type RoleMembershipRef struct {
	// Role is the role, on YDB the group, that has the member.
	Role string `json:"role"`
	// Member is the role that holds Role's privileges.
	Member string `json:"member"`
	// Options are the membership options: the ones the declaration states in
	// RoleMembershipsAdded, and the ones the database reports in
	// RoleMembershipsRemoved. An option the server does not report, such as
	// INHERIT before PostgreSQL 16, is nil.
	Options schemamodel.RoleMembershipOptions `json:"options,omitzero"`
	// AfterRevokes reports that granting the membership closes a loop of
	// memberships through one the same diff revokes, so the grant can only
	// run after the revokes. PostgreSQL and MySQL refuse a grant that closes
	// a loop. A planner grants every other membership before it revokes one,
	// so a statement that fails leaves each member with at least the
	// memberships it held. On a membership in RoleMembershipsRemoved it says
	// the same of the grant that reverses the diff, which runs in the state
	// the diff leaves.
	AfterRevokes bool `json:"after_revokes,omitempty"`
}

// RoleMembershipChange is one membership both sides hold, whose options differ.
//
// A declaration that states no option means the target's default for it, which
// is admin false, set true, and inherit as the member role's own attribute. So
// a membership holding the defaults matches a declaration stating none, and so
// matches one stating exactly those values, and a membership holding another
// value is changed back to the default. An option the server does not report
// is not compared.
//
// From holds every option the database reports, and To the value each of those
// options takes once the plan has run, defaults resolved. An option differs
// where both are set and unequal.
type RoleMembershipChange struct {
	// Role is the role that has the member.
	Role string `json:"role"`
	// Member is the role that holds Role's privileges.
	Member string `json:"member"`
	// From are the options the database holds.
	From schemamodel.RoleMembershipOptions `json:"from"`
	// To are the options the membership holds after the plan.
	To schemamodel.RoleMembershipOptions `json:"to"`
}

// GrantRef identifies one PostgreSQL privilege grant.
type GrantRef struct {
	// DatabasePattern is an exact database grant spelling for a target
	// with literal grant names or a revoke of an existing pattern.
	DatabasePattern string `json:"-"`
	// Role is the role receiving or losing the privilege.
	Role string `json:"role"`

	// Privilege is the individual privilege, e.g. SELECT, INSERT, or USAGE.
	Privilege string `json:"privilege"`

	// ObjectType is the target kind: TABLE, SCHEMA, SEQUENCE, or a routine
	// kind (FUNCTION, PROCEDURE, ROUTINE).
	ObjectType string `json:"object_type"`

	// ObjectName is the target table, schema or routine name.
	ObjectName string `json:"object_name"`

	// Arguments are a routine target's argument types, which are part of its
	// identity; empty for every other target.
	Arguments string `json:"arguments,omitempty"`

	// Column names the column of a table target the privilege is limited to;
	// empty for a privilege on the whole object.
	Column string `json:"column,omitempty"`

	// WithOption records whether the grant has WITH GRANT OPTION.
	WithOption bool `json:"with_option"`

	// GrantedBy is the grantor reported by a live database read. A declaration
	// does not specify it, and an offline comparison may leave it empty.
	GrantedBy string `json:"granted_by,omitempty"`
	// ObjectOwner is the target owner's role in the live read. It is planning
	// context and is absent from an offline declaration.
	ObjectOwner string `json:"-"`

	// Denied marks a row of [SchemaDiff.CurrentPartialRevokes] that is a SQL
	// Server DENY; the others there are the REVOKE rows SQL Server keeps for a
	// column revoked under a grant on its whole table. A GRANT or a REVOKE of
	// a permission on a whole object takes the DENY rows of it on the object's
	// columns, and a plan denies again the ones the diff keeps. It is set
	// nowhere else and is not on the wire.
	Denied bool `json:"-"`
}

// OnRelation reports a grant on a table or a view: an engine names a view as
// either in its access model.
func (g GrantRef) OnRelation() bool {
	return strings.EqualFold(g.ObjectType, "TABLE") || strings.EqualFold(g.ObjectType, "VIEW")
}
