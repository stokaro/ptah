package mssqlschema

import (
	"cmp"
	"fmt"
	"slices"
	"strings"

	"ptah.run/core/objectidentity"
	"ptah.run/core/platform"
	"ptah.run/core/platform/identifier"
	"ptah.run/core/schemaext"
)

// PredicateType is what a predicate does to the rows of its table.
type PredicateType string

const (
	// Filter silently leaves out of a read the rows its function admits no
	// row for.
	Filter PredicateType = "FILTER"
	// Block refuses a write whose rows its function admits no row for.
	Block PredicateType = "BLOCK"
)

// BlockOperation is the write a block predicate is evaluated for, and whether
// on the rows before or after it. AFTER UPDATE and BEFORE UPDATE are
// different predicates: the first checks the new values, the second the old.
type BlockOperation string

const (
	// AfterInsert checks the rows an INSERT writes.
	AfterInsert BlockOperation = "AFTER INSERT"
	// AfterUpdate checks the values an UPDATE writes.
	AfterUpdate BlockOperation = "AFTER UPDATE"
	// BeforeUpdate checks the values an UPDATE replaces.
	BeforeUpdate BlockOperation = "BEFORE UPDATE"
	// BeforeDelete checks the rows a DELETE removes.
	BeforeDelete BlockOperation = "BEFORE DELETE"
)

// ObjectName is a schema-qualified name as SQL Server stores it: both parts
// are required, and each keeps its exact text.
type ObjectName struct {
	Schema string `json:"schema"`
	Name   string `json:"name"`
}

// Predicate binds one inline table-valued function to one table.
//
// Arguments are the function's arguments in its parameter order, each a
// column name of Table or an expression, as the statement writes them. A block
// predicate with no Operation is evaluated for every write; a filter
// predicate never has one.
type Predicate struct {
	Type      PredicateType  `json:"type"`
	Function  ObjectName     `json:"function"`
	Arguments []string       `json:"arguments,omitempty"`
	Table     ObjectName     `json:"table"`
	Operation BlockOperation `json:"operation,omitempty"`
}

// DesiredSecurityPolicy declares one SQL Server security policy. Its schema
// and name are its object identity (see [SecurityPolicyRef]), never fields
// here.
//
// An omitted value requests SQL Server's documented default: nil Enabled is
// STATE = ON, and nil SchemaBinding is SCHEMABINDING = ON.
type DesiredSecurityPolicy struct {
	// Predicates are the policy's bindings. Order carries no meaning, so
	// equality and the canonical encoding treat them as a set.
	Predicates    []Predicate `json:"predicates"`
	Enabled       *bool       `json:"enabled,omitempty"`
	SchemaBinding *bool       `json:"schema_binding,omitempty"`
	// NotForReplication leaves the policy out of the writes a replication
	// agent makes.
	NotForReplication bool `json:"not_for_replication,omitempty"`
	// StructName preserves the Go struct a declaration was read from. It has no
	// server counterpart and does not change the policy.
	StructName string `json:"struct_name,omitempty"`
	// ResolveTableSchema reports that the declaration wrote no schema for the
	// tables its predicates bind. Each predicate names its table in dbo, the
	// default schema of a database owner, and a comparison reads it in the
	// default schema of the connection ([DesiredSecurityPolicy.ResolvedIn]).
	// The renderer reads the schema of that one table when the statement
	// runs. A policy that binds several tables requires explicit schemas.
	ResolveTableSchema bool `json:"resolve_table_schema,omitempty"`
	// ResolveSchema reports that the declaration wrote no schema for the
	// policy either, so a statement that names the policy names it in the
	// schema it reads for the table. It requires ResolveTableSchema.
	ResolveSchema bool `json:"resolve_schema,omitempty"`
	// Normalized is the connected server's spelling of Predicates, one for
	// each, as sys.security_predicates reports them for a policy created from
	// this declaration. A predicate whose comparison needs no server, because
	// the database holds none in its slot or the offline comparison decides,
	// stands there as declared. A normalization probe attaches it and a
	// comparison reads it in place of the declared arguments; nothing renders
	// it. Nil means no server answered.
	Normalized []Predicate `json:"normalized,omitempty"`
}

// ObservedSecurityPolicy is a policy as sys.security_policies and
// sys.security_predicates report it. Every value is definite: a reader that
// cannot establish one records a coverage limit for the policy instead of
// filling in a default.
type ObservedSecurityPolicy struct {
	Predicates        []Predicate `json:"predicates"`
	Enabled           bool        `json:"enabled"`
	SchemaBinding     bool        `json:"schema_binding"`
	NotForReplication bool        `json:"not_for_replication"`
}

// Kind returns the security policy model identity.
func (*DesiredSecurityPolicy) Kind() schemaext.Kind { return SecurityPolicyKind }

// Kind returns the security policy model identity.
func (*ObservedSecurityPolicy) Kind() schemaext.Kind { return SecurityPolicyKind }

// HoldsSchemaName reports true: sys.objects holds a security policy in the
// object namespace of its schema, beside the tables and the constraints there
// ([schemaext.SchemaNameHolder]). Measured on SQL Server 2025, ADD CONSTRAINT
// of a CHECK named as a security policy of the schema fails with error 2714.
func (*DesiredSecurityPolicy) HoldsSchemaName() bool { return true }

// HoldsSchemaName reports true, as for
// [DesiredSecurityPolicy.HoldsSchemaName].
func (*ObservedSecurityPolicy) HoldsSchemaName() bool { return true }

// IdentifierNames returns the names of the tables the predicates bind and of the
// functions they call, which a comparison pairs with the held ones under the
// database's collation.
func (v *DesiredSecurityPolicy) IdentifierNames() []string {
	if v == nil {
		return nil
	}
	return predicateNames(v.Predicates)
}

// IdentifierNames returns the names an observation holds, as for
// [DesiredSecurityPolicy.IdentifierNames].
func (v *ObservedSecurityPolicy) IdentifierNames() []string {
	if v == nil {
		return nil
	}
	return predicateNames(v.Predicates)
}

func predicateNames(predicates []Predicate) []string {
	names := make([]string, 0, 4*len(predicates))
	for _, predicate := range predicates {
		names = append(names, predicate.Table.Schema, predicate.Table.Name, predicate.Function.Schema, predicate.Function.Name)
	}
	return names
}

// ResolvedIn returns the declaration as a connection whose default schema is
// schema reads it: the table its predicates bind is in that schema where the
// declaration wrote none ([DesiredSecurityPolicy.ResolveTableSchema]). A
// declaration that wrote the schema, and an empty schema, return v itself.
// Otherwise the result is a copy that still says the schema was not written,
// so a statement made of it reads the schema when it runs.
func (v *DesiredSecurityPolicy) ResolvedIn(schema string) *DesiredSecurityPolicy {
	if v == nil || !v.ResolveTableSchema || schema == "" {
		return v
	}
	resolved := v.Copy()
	for _, predicates := range [][]Predicate{resolved.Predicates, resolved.Normalized} {
		for i := range predicates {
			predicates[i].Table.Schema = schema
		}
	}
	return resolved
}

// Clone returns an independent declaration. A nil receiver remains typed nil.
func (v *DesiredSecurityPolicy) Clone() schemaext.Value { return v.Copy() }

// Copy is [DesiredSecurityPolicy.Clone] without the interface: it shares no
// slice or pointer with v, and a nil receiver returns nil.
func (v *DesiredSecurityPolicy) Copy() *DesiredSecurityPolicy {
	if v == nil {
		return nil
	}
	cloned := *v
	cloned.Predicates = clonePredicates(v.Predicates)
	cloned.Normalized = clonePredicates(v.Normalized)
	cloned.Enabled, cloned.SchemaBinding = cloneFlag(v.Enabled), cloneFlag(v.SchemaBinding)
	return &cloned
}

// WithSchemaRenamed returns the identity and a copy of the declaration with the
// policy, the tables it binds and the predicate functions it calls in the
// schema to where they are in from; see [schemaext.SchemaRenamer]. Left in from,
// a predicate secures a table of another schema and leaves the policy's own
// open. The arguments of a predicate are SQL text and stay as written.
func (v *DesiredSecurityPolicy) WithSchemaRenamed(subject objectidentity.ID, from, to string) (objectidentity.ID, schemaext.Value) {
	if v == nil {
		return subject, (*DesiredSecurityPolicy)(nil)
	}
	renamed := v.Copy()
	for _, predicates := range [][]Predicate{renamed.Predicates, renamed.Normalized} {
		for i := range predicates {
			for _, name := range []*ObjectName{&predicates[i].Table, &predicates[i].Function} {
				if name.Schema == from {
					name.Schema = to
				}
			}
		}
	}
	if subject.Schema.Authored() == from {
		subject = SecurityPolicyRef(to, subject.Name.Source)
	}
	return subject, renamed
}

// Clone returns an independent observation. A nil receiver remains typed nil.
func (v *ObservedSecurityPolicy) Clone() schemaext.Value { return v.Copy() }

// Copy is [ObservedSecurityPolicy.Clone] without the interface: it shares no
// slice with v, and a nil receiver returns nil.
func (v *ObservedSecurityPolicy) Copy() *ObservedSecurityPolicy {
	if v == nil {
		return nil
	}
	cloned := *v
	cloned.Predicates = clonePredicates(v.Predicates)
	return &cloned
}

// Equal compares declarations field by field, the predicates as a set,
// without resolving defaults: an omitted state is not equal to STATE = ON
// here.
func (v *DesiredSecurityPolicy) Equal(other schemaext.Value) bool {
	right, ok := other.(*DesiredSecurityPolicy)
	if !ok || v == nil || right == nil {
		return ok && v == nil && right == nil
	}
	return samePredicates(v.Predicates, right.Predicates) && equalFlag(v.Enabled, right.Enabled) &&
		equalFlag(v.SchemaBinding, right.SchemaBinding) && v.NotForReplication == right.NotForReplication &&
		v.ResolveTableSchema == right.ResolveTableSchema && v.ResolveSchema == right.ResolveSchema &&
		v.StructName == right.StructName && samePredicates(v.Normalized, right.Normalized)
}

// Equal compares observations field by field, the predicates as a set.
func (v *ObservedSecurityPolicy) Equal(other schemaext.Value) bool {
	right, ok := other.(*ObservedSecurityPolicy)
	if !ok || v == nil || right == nil {
		return ok && v == nil && right == nil
	}
	return samePredicates(v.Predicates, right.Predicates) && v.Enabled == right.Enabled &&
		v.SchemaBinding == right.SchemaBinding && v.NotForReplication == right.NotForReplication
}

// SecurityPolicyRef builds a policy identity from its schema and name under
// SQL Server's offline identifier rules. A policy belongs to its schema, so
// the identity has no table parent: one policy may bind several tables. An
// empty schema takes the default and is marked as defaulted.
//
// The parts are the names the catalog stores and are used as they are,
// without trimming: a bracketed name keeps its spaces.
func SecurityPolicyRef(schema, name string) objectidentity.ID {
	return SecurityPolicyRefWith(identifier.ForDialect(platform.SQLServer), schema, name)
}

// SecurityPolicyRefWith builds the identity under explicit identifier rules,
// which is how a comparison pairs a declaration and an observation under a
// database's collation. Like [SecurityPolicyRef], it does not trim the parts.
func SecurityPolicyRefWith(semantics identifier.Semantics, schema, name string) objectidentity.ID {
	ref := objectidentity.NewBuilder(semantics).TablePartsVerbatim(schema, name)
	ref.Kind = objectidentity.Kind(SecurityPolicyKind)
	return ref
}

// ValidateSecurityPolicyRef requires an identity of this kind with no parent,
// catalog or signature, and a schema and a name that are valid text holding
// more than white space. SQL Server accepts a policy named `[ ]`, measured on
// SQL Server 2025, but compares names without their trailing spaces, so such
// a name equals the empty one; it is refused here. The refusal wraps
// [schemaext.ErrInvalidValue]. It is not a [schemaext.InvalidModelError],
// since an identity belongs to no representation; the object constructors
// type it.
func ValidateSecurityPolicyRef(ref objectidentity.ID) error {
	if ref.Kind != objectidentity.Kind(SecurityPolicyKind) || ref.Name.Normalized == "" || ref.Schema.Normalized == "" ||
		!ref.Parent.Empty() || !ref.Database.Empty() || !ref.Namespace.IsZero() || !ref.Catalog.Empty() || !ref.Signature.IsZero() {
		return fmt.Errorf("%w: a security policy requires a schema and a name, and no table parent", schemaext.ErrInvalidValue)
	}
	return validName("policy", ObjectName{Schema: ref.Schema.Source, Name: ref.Name.Source})
}

// DesiredSecurityPolicyObject captures a copy of one authored policy under
// ref. An invalid ref or policy is refused with a desired
// [schemaext.InvalidModelError] and the zero Object.
func DesiredSecurityPolicyObject(ref objectidentity.ID, policy DesiredSecurityPolicy) (schemaext.Object, error) {
	if err := ValidateSecurityPolicyRef(ref); err != nil {
		return schemaext.Object{}, modelError(schemaext.Desired, err)
	}
	if err := ValidateDesiredSecurityPolicy(&policy); err != nil {
		return schemaext.Object{}, err
	}
	return schemaext.Object{Ref: ref, Value: policy.Copy()}, nil
}

// ObservedSecurityPolicyObject captures a copy of one policy a read reported
// under ref. An invalid ref or policy is refused with an observed
// [schemaext.InvalidModelError] and the zero Object.
func ObservedSecurityPolicyObject(ref objectidentity.ID, policy ObservedSecurityPolicy) (schemaext.Object, error) {
	if err := ValidateSecurityPolicyRef(ref); err != nil {
		return schemaext.Object{}, modelError(schemaext.Observed, err)
	}
	if err := ValidateObservedSecurityPolicy(&policy); err != nil {
		return schemaext.Object{}, err
	}
	return schemaext.Object{Ref: ref, Value: policy.Copy()}, nil
}

// ValidateDesiredSecurityPolicy checks representation invariants: each
// predicate well formed, no two predicates for one operation on one table,
// which SQL Server refuses, and a struct name that is valid text. A policy may hold
// no predicate: CREATE SECURITY POLICY without one succeeds, measured on SQL
// Server 2025. A nil v is refused. A refusal is a desired
// [schemaext.InvalidModelError] wrapping [schemaext.ErrInvalidValue].
func ValidateDesiredSecurityPolicy(v *DesiredSecurityPolicy) error {
	if v == nil {
		return modelError(schemaext.Desired, fmt.Errorf("%w: nil security policy declaration", schemaext.ErrInvalidValue))
	}
	if err := validatePredicates(v.Predicates); err != nil {
		return modelError(schemaext.Desired, err)
	}
	if err := validText("struct name", v.StructName); err != nil {
		return modelError(schemaext.Desired, err)
	}
	if v.ResolveSchema && !v.ResolveTableSchema {
		return modelError(schemaext.Desired, fmt.Errorf("%w: a security policy resolves its schema from its table's, "+
			"so it resolves its table's schema too", schemaext.ErrInvalidValue))
	}
	if v.ResolveTableSchema {
		if len(v.Predicates) == 0 {
			return modelError(schemaext.Desired, fmt.Errorf("%w: a security policy needs a table to resolve its schema", schemaext.ErrInvalidValue))
		}
		table := v.Predicates[0].Table
		if slices.ContainsFunc(v.Predicates[1:], func(predicate Predicate) bool { return predicate.Table != table }) {
			return modelError(schemaext.Desired, fmt.Errorf("%w: qualify every table of a security policy that binds multiple tables", schemaext.ErrInvalidValue))
		}
	}
	if v.Normalized != nil {
		if err := validatePredicates(v.Normalized); err != nil {
			return modelError(schemaext.Desired, err)
		}
		if !sameSlots(v.Predicates, v.Normalized) {
			return modelError(schemaext.Desired, fmt.Errorf("%w: a normalized security policy holds one predicate for each declared one, in its slot",
				schemaext.ErrInvalidValue))
		}
	}
	return nil
}

// sameSlots reports whether two predicate lists hold the same slots, a type
// and an operation on a table each, compared by their exact spelling.
func sameSlots(left, right []Predicate) bool {
	if len(left) != len(right) {
		return false
	}
	for _, want := range left {
		if !slices.ContainsFunc(right, func(got Predicate) bool {
			return got.Type == want.Type && got.Operation == want.Operation && got.Table == want.Table
		}) {
			return false
		}
	}
	return true
}

// ValidateObservedSecurityPolicy checks that each predicate of an observation
// is well formed and that no two cover one operation on one table. An
// observation may hold no predicate, as a declaration may. A nil v is
// refused. A refusal is an observed [schemaext.InvalidModelError] wrapping
// [schemaext.ErrInvalidValue].
func ValidateObservedSecurityPolicy(v *ObservedSecurityPolicy) error {
	if v == nil {
		return modelError(schemaext.Observed, fmt.Errorf("%w: nil security policy observation", schemaext.ErrInvalidValue))
	}
	if err := validatePredicates(v.Predicates); err != nil {
		return modelError(schemaext.Observed, err)
	}
	return nil
}

// validatePredicates checks each predicate and the predicates of each table
// together. SQL Server allows at most one predicate of a policy for a
// particular operation against a particular table: one filter, and one block
// predicate per operation, where a block predicate without an operation
// covers them all. Measured on SQL Server 2025, either second predicate is
// refused with Msg 33262.
//
// Tables are told apart by [ObjectName.ConflictKey], since the collation that
// decides which names are one table is not known offline. On a
// case-insensitive database `app.orders`, `APP.Orders` and `app.orders  ` are
// one table, and SQL Server refuses a second filter on any of them with the
// same Msg 33262.
func validatePredicates(predicates []Predicate) error {
	type slot struct {
		table     ObjectName
		kind      PredicateType
		operation BlockOperation
	}
	type blocks struct {
		count, everyOperation int
	}
	seen := make(map[slot]bool, len(predicates))
	perTable := make(map[ObjectName]*blocks)
	for _, predicate := range predicates {
		if err := validatePredicate(predicate); err != nil {
			return err
		}
		table := predicate.Table.ConflictKey()
		key := slot{table: table, kind: predicate.Type, operation: predicate.Operation}
		if seen[key] {
			return fmt.Errorf("%w: table %s has two %s predicates", schemaext.ErrInvalidValue, predicate.Table, describe(predicate))
		}
		seen[key] = true
		if predicate.Type != Block {
			continue
		}
		counted := perTable[table]
		if counted == nil {
			counted = &blocks{}
			perTable[table] = counted
		}
		counted.count++
		if predicate.Operation == "" {
			counted.everyOperation++
		}
		if counted.everyOperation > 0 && counted.count > 1 {
			return fmt.Errorf("%w: table %s has a BLOCK predicate for every operation beside another BLOCK predicate", schemaext.ErrInvalidValue, predicate.Table)
		}
	}
	return nil
}

// ConflictKey returns the key under which two spellings of a name are one
// object on a case-insensitive SQL Server database: each part with its trailing
// spaces removed, since SQL Server compares names without them, and its letter
// case folded.
//
// The database's collation is not known here, so the key can be wrong in both
// directions. A case-sensitive database holds `Orders` and `orders` as two
// tables, and a rule keyed by this treats them as one; a key that kept them
// apart lets a case-insensitive server refuse at apply instead. A collation
// that also ignores accents, such as Latin1_General_CI_AI, has `Café` and
// `Cafe` as one table, and this key tells them apart, so equal keys mean "may
// be one" and different keys do not mean "are two".
func (n ObjectName) ConflictKey() ObjectName {
	return ObjectName{Schema: conflictName(n.Schema), Name: conflictName(n.Name)}
}

func conflictName(name string) string {
	return strings.ToLower(strings.TrimRight(name, " "))
}

// validatePredicate checks one binding: a known type, an operation only on a
// block predicate and only one of the four, qualified function and table
// names, and arguments that are not empty.
func validatePredicate(predicate Predicate) error {
	switch predicate.Type {
	case Filter:
		if predicate.Operation != "" {
			return fmt.Errorf("%w: a FILTER predicate takes no operation, got %q", schemaext.ErrInvalidValue, predicate.Operation)
		}
	case Block:
		if predicate.Operation != "" && !slices.Contains([]BlockOperation{AfterInsert, AfterUpdate, BeforeUpdate, BeforeDelete}, predicate.Operation) {
			return fmt.Errorf("%w: unknown BLOCK predicate operation %q", schemaext.ErrInvalidValue, predicate.Operation)
		}
	default:
		return fmt.Errorf("%w: unknown predicate type %q", schemaext.ErrInvalidValue, predicate.Type)
	}
	if err := validName("predicate function", predicate.Function); err != nil {
		return err
	}
	if err := validName("predicate table", predicate.Table); err != nil {
		return err
	}
	for _, argument := range predicate.Arguments {
		if strings.TrimSpace(argument) == "" {
			return fmt.Errorf("%w: a predicate argument cannot be empty", schemaext.ErrInvalidValue)
		}
		if err := validText("predicate argument", argument); err != nil {
			return err
		}
	}
	return nil
}

// validName requires both parts of a qualified name, which SQL Server binds by
// schema, each holding more than white space.
func validName(field string, name ObjectName) error {
	if strings.TrimSpace(name.Schema) == "" || strings.TrimSpace(name.Name) == "" {
		return fmt.Errorf("%w: a %s needs its schema and its name", schemaext.ErrInvalidValue, field)
	}
	if err := validText(field+" schema", name.Schema); err != nil {
		return err
	}
	return validText(field+" name", name.Name)
}

// describe names a predicate's slot for messages: FILTER, or BLOCK with its
// operation.
func describe(predicate Predicate) string {
	if predicate.Operation == "" {
		return string(predicate.Type)
	}
	return string(predicate.Type) + " " + string(predicate.Operation)
}

// String renders the name as T-SQL writes it: each part bracketed, with a
// closing bracket inside a part doubled, as QUOTENAME does.
func (n ObjectName) String() string {
	return bracket(n.Schema) + "." + bracket(n.Name)
}

func bracket(part string) string {
	return "[" + strings.ReplaceAll(part, "]", "]]") + "]"
}

// comparePredicates orders predicates by table, type, operation, function and
// arguments, each by its bytes.
func comparePredicates(a, b Predicate) int {
	return cmp.Or(
		cmp.Compare(a.Table.Schema, b.Table.Schema), cmp.Compare(a.Table.Name, b.Table.Name),
		cmp.Compare(a.Type, b.Type), cmp.Compare(a.Operation, b.Operation),
		cmp.Compare(a.Function.Schema, b.Function.Schema), cmp.Compare(a.Function.Name, b.Function.Name),
		slices.Compare(a.Arguments, b.Arguments),
	)
}

// sortPredicates puts predicates in their canonical order in place.
func sortPredicates(predicates []Predicate) {
	slices.SortFunc(predicates, comparePredicates)
}

// samePredicates compares two predicate lists as sets. Sorting moves whole
// predicates, so shallow copies leave the arguments shared and unchanged.
func samePredicates(left, right []Predicate) bool {
	if len(left) != len(right) {
		return false
	}
	left, right = slices.Clone(left), slices.Clone(right)
	sortPredicates(left)
	sortPredicates(right)
	return slices.EqualFunc(left, right, func(a, b Predicate) bool {
		return comparePredicates(a, b) == 0
	})
}

func clonePredicates(predicates []Predicate) []Predicate {
	if predicates == nil {
		return nil
	}
	cloned := slices.Clone(predicates)
	for i := range cloned {
		cloned[i].Arguments = slices.Clone(predicates[i].Arguments)
	}
	return cloned
}

func cloneFlag(value *bool) *bool {
	if value == nil {
		return nil
	}
	return new(*value)
}

func equalFlag(left, right *bool) bool {
	if left == nil || right == nil {
		return left == right
	}
	return *left == *right
}
