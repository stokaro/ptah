package pgtype

import (
	"cmp"
	"fmt"
	"slices"
	"strings"

	"ptah.run/core/objectidentity"
	"ptah.run/core/schemaext"
	"ptah.run/core/sqlutil"
	"ptah.run/internal/pgcollation"
)

// DesiredDomain declares a domain: a base type with an optional COLLATE, an
// optional NOT NULL, an optional DEFAULT and any number of CHECK constraints.
// The domain's schema and name are its object identity, never fields here.
type DesiredDomain struct {
	// BaseType is the type the domain constrains, as the declaration writes
	// it, such as "TEXT" or "numeric(10,2)".
	BaseType string `json:"base_type"`
	// Collate is the collation of the domain's COLLATE clause, in the spelling
	// a column's collation has: the name as the catalog holds it, `C`, or both
	// parts quoted for one that names its schema, `"app"."MixedCase"`. It is
	// empty where the domain takes its base type's.
	Collate string `json:"collate,omitempty"`
	// NotNull writes NOT NULL.
	NotNull bool `json:"not_null,omitempty"`
	// Default is a literal default, written as a literal of BaseType.
	Default string `json:"default,omitempty"`
	// DefaultExpr is a default expression, written as it is. CREATE DOMAIN
	// holds one default, and a declaration that states both writes this one.
	DefaultExpr string `json:"default_expr,omitempty"`
	// Checks are the CHECK constraints, whose expressions name the value VALUE.
	// A name is empty for the one the server assigns.
	Checks []DomainCheck `json:"checks,omitempty"`
	// Comment is the domain's comment, empty for none.
	Comment string `json:"comment,omitempty"`
	// StructName preserves the Go struct a declaration was read from. It has
	// no server counterpart and does not change the domain.
	StructName string `json:"struct_name,omitempty"`
	// Normalized is what the connected server answered about Checks and the
	// default, attached by a live comparison before the comparison runs. Nil
	// means no server was asked. A source never writes it.
	Normalized *NormalizedDomain `json:"normalized,omitempty"`
}

// NormalizedDomain is what a server answered about a declaration's CHECK
// constraints and its default.
type NormalizedDomain struct {
	// Checks answers for each of [DesiredDomain.Checks], in that order.
	Checks []NormalizedExpression `json:"checks,omitempty"`
	// Default answers for the default, zero where the declaration states none.
	Default NormalizedExpression `json:"default,omitzero"`
	// Unanswered is why the server said nothing about any of them, such as a
	// privilege the role lacks. Checks and Default are empty then.
	Unanswered string `json:"unanswered,omitempty"`
}

// NormalizedExpression is one declared expression after the rewrite the catalog
// form went through, or the server's refusal of it. A server refuses an
// expression that names what is not there yet, such as a function the same plan
// creates, so a refused one is never what the catalog holds.
type NormalizedExpression struct {
	SQL     string `json:"sql,omitempty"`
	Refused string `json:"refused,omitempty"`
}

// ObservedDomain is a domain as the catalog reports it.
type ObservedDomain struct {
	// BaseType is the base type in the catalog's own spelling.
	BaseType string `json:"base_type"`
	// NotNull reports NOT NULL.
	NotNull bool `json:"not_null,omitempty"`
	// Default is the default expression the catalog stores, empty for none.
	Default string `json:"default,omitempty"`
	// Check is the domain's CHECK expressions joined with AND, empty for
	// none.
	Check string `json:"check,omitempty"`
	// Checks names each CHECK the catalog holds, beside the expression the
	// server stores for it, in catalog order. ALTER DOMAIN removes a
	// constraint by its name. It is empty
	// where the domain has none and where the read could not enumerate them.
	Checks []DomainCheck `json:"checks,omitempty"`
	// Collate is the collation of the domain's COLLATE clause, spelled as
	// [DesiredDomain.Collate] is, and empty where the domain takes its base
	// type's.
	Collate string `json:"collate,omitempty"`
	// Collation is the collation a column of the domain takes when it names
	// none: the one the domain declares, or its base type's. It is empty for
	// the database default and for a base type with no collation.
	Collation string `json:"collation,omitempty"`
	// Comment is the domain's comment, empty for none.
	Comment string `json:"comment,omitempty"`
}

// DomainCheck is one CHECK of a domain. The catalog names every one it holds,
// and a declaration leaves the name empty for the one the server assigns.
type DomainCheck struct {
	Name       string `json:"name"`
	Expression string `json:"expression"`
}

// Kind returns the domain model identity.
func (*DesiredDomain) Kind() schemaext.Kind { return DomainKind }

// Kind returns the domain model identity.
func (*ObservedDomain) Kind() schemaext.Kind { return DomainKind }

// DefinedType reports the domain under [objectidentity.KindDomain], naming its
// base type; see [schemaext.TypeDefiner].
func (v *DesiredDomain) DefinedType(ref objectidentity.ID) schemaext.DefinedType {
	return definedType(ref, v.BaseType)
}

// DefinedType reports the domain under [objectidentity.KindDomain], naming its
// base type; see [schemaext.TypeDefiner].
func (v *ObservedDomain) DefinedType(ref objectidentity.ID) schemaext.DefinedType {
	return definedType(ref, v.BaseType)
}

// WithReferences returns an independent copy of the declaration with its base
// type and its collation replaced by respell's answers for them. The default
// and the CHECK constraints are expressions and stay as written.
func (v *DesiredDomain) WithReferences(respell func(string) string) schemaext.Value {
	copied := v.Copy()
	copied.BaseType, copied.Collate = respell(copied.BaseType), respelledCollation(copied.Collate, respell)
	return copied
}

// respelledCollation is collate with the name it is replaced by respell's answer
// for it. A collation that names no schema is a name and no SQL text, so there
// is nothing in it to respell.
func respelledCollation(collate string, respell func(string) string) string {
	named, err := pgcollation.Read(collate)
	if err != nil || named.Schema == "" {
		return collate
	}
	respelled, err := pgcollation.Read(respell(named.SQL()))
	if err != nil {
		return collate
	}
	return respelled.Model()
}

// Clone returns an independent declaration. A nil receiver remains typed nil.
func (v *DesiredDomain) Clone() schemaext.Value { return v.Copy() }

// Copy is [DesiredDomain.Clone] without the interface. A nil receiver returns
// nil.
func (v *DesiredDomain) Copy() *DesiredDomain {
	if v == nil {
		return nil
	}
	copied := *v
	copied.Checks = slices.Clone(v.Checks)
	if v.Normalized != nil {
		normalized := *v.Normalized
		normalized.Checks = slices.Clone(v.Normalized.Checks)
		copied.Normalized = &normalized
	}
	return &copied
}

// Clone returns an independent observation. A nil receiver remains typed nil.
func (v *ObservedDomain) Clone() schemaext.Value { return v.Copy() }

// Copy is [ObservedDomain.Clone] without the interface. A nil receiver
// returns nil.
func (v *ObservedDomain) Copy() *ObservedDomain {
	if v == nil {
		return nil
	}
	copied := *v
	copied.Checks = slices.Clone(v.Checks)
	return &copied
}

// Equal reports whether other declares the same domain in the same words.
// Two nil declarations are equal.
func (v *DesiredDomain) Equal(other schemaext.Value) bool {
	w, ok := other.(*DesiredDomain)
	if !ok || v == nil || w == nil {
		return ok && v == nil && w == nil
	}
	return v.BaseType == w.BaseType && v.Collate == w.Collate && v.NotNull == w.NotNull && v.Default == w.Default &&
		v.DefaultExpr == w.DefaultExpr && slices.Equal(v.Checks, w.Checks) && v.Comment == w.Comment && v.StructName == w.StructName &&
		equalNormalized(v.Normalized, w.Normalized)
}

// Equal reports whether other observes the same domain, its CHECK
// constraints in the same order. Two nil observations are equal.
func (v *ObservedDomain) Equal(other schemaext.Value) bool {
	w, ok := other.(*ObservedDomain)
	if !ok || v == nil || w == nil {
		return ok && v == nil && w == nil
	}
	return v.BaseType == w.BaseType && v.Collate == w.Collate && v.NotNull == w.NotNull && v.Default == w.Default && v.Check == w.Check &&
		slices.Equal(v.Checks, w.Checks) && v.Collation == w.Collation && v.Comment == w.Comment
}

func equalNormalized(a, b *NormalizedDomain) bool {
	if a == nil || b == nil {
		return a == nil && b == nil
	}
	return a.Default == b.Default && a.Unanswered == b.Unanswered && slices.Equal(a.Checks, b.Checks)
}

// Desired is the declaration that keeps the observed domain as it is. A
// default the catalog stores reads as an expression where it looks like one
// and as a literal otherwise, the rule a read of a column default follows.
// Each CHECK keeps its name, including the one the server gives an unnamed
// CHECK: the observation carries no domain name to tell the two apart, and
// either name creates the same constraint. A read that could not enumerate the
// constraints leaves one, joined and unnamed.
func (v *ObservedDomain) Desired() *DesiredDomain {
	if v == nil {
		return nil
	}
	declared := &DesiredDomain{BaseType: v.BaseType, Collate: v.Collate, NotNull: v.NotNull, Checks: slices.Clone(v.Checks), Comment: v.Comment}
	if len(v.Checks) == 0 && v.Check != "" {
		declared.Checks = []DomainCheck{{Expression: v.Check}}
	}
	if strings.TrimSpace(v.Default) != "" {
		if sqlutil.DefaultLooksLikeExpression(v.Default) {
			declared.DefaultExpr = v.Default
		} else {
			declared.Default = v.Default
		}
	}
	return declared
}

// Observed is the observation a declaration predicts: its base type, NOT
// NULL, the default it writes, which is the expression where it states one,
// and its CHECK constraints. The constraints and the default are in the
// server's spelling where [DesiredDomain.Normalized] holds one, since that is
// what the catalog reports, and as written otherwise. It enumerates the
// constraints only where the declaration names each of them, because otherwise
// only the server does.
func (v *DesiredDomain) Observed() *ObservedDomain {
	if v == nil {
		return nil
	}
	defaultValue := cmp.Or(v.DefaultExpr, v.Default)
	if v.Normalized != nil {
		defaultValue = cmp.Or(v.Normalized.Default.SQL, defaultValue)
	}
	observed := &ObservedDomain{BaseType: v.BaseType, Collate: v.Collate, NotNull: v.NotNull, Default: defaultValue, Comment: v.Comment}
	checks := make([]DomainCheck, 0, len(v.Checks))
	for i, check := range v.Checks {
		checks = append(checks, DomainCheck{Name: check.Name, Expression: v.checkSQL(i)})
	}
	observed.Check = joinedChecks(checks)
	if !slices.ContainsFunc(checks, func(check DomainCheck) bool { return check.Name == "" }) && len(checks) > 0 {
		observed.Checks = checks
	}
	return observed
}

// checkSQL is the expression of the CHECK at index in the server's spelling
// where the server gave one, and as declared otherwise.
func (v *DesiredDomain) checkSQL(index int) string {
	if v.Normalized != nil && index < len(v.Normalized.Checks) {
		return cmp.Or(v.Normalized.Checks[index].SQL, v.Checks[index].Expression)
	}
	return v.Checks[index].Expression
}

// matchChecks pairs the declared constraints with held ones. kept says which of
// held a declared one is, and missing lists the declared ones that no held one
// is. Named ones are paired first, so an unnamed one with the same expression
// leaves a constraint to the declaration that names it.
func (v *DesiredDomain) matchChecks(held []DomainCheck) (kept []bool, missing []int) {
	kept = make([]bool, len(held))
	pair := func(index int) {
		check := v.Checks[index]
		for at, candidate := range held {
			if !kept[at] && candidate.Expression == v.checkSQL(index) && (check.Name == "" || check.Name == candidate.Name) && !v.refusedCheck(index) {
				kept[at] = true
				return
			}
		}
		missing = append(missing, index)
	}
	for _, named := range []bool{true, false} {
		for index, check := range v.Checks {
			if (check.Name != "") == named {
				pair(index)
			}
		}
	}
	slices.Sort(missing)
	return kept, missing
}

// refusedCheck reports whether the server refused the CHECK at index.
func (v *DesiredDomain) refusedCheck(index int) bool {
	return v.Normalized != nil && index < len(v.Normalized.Checks) && v.Normalized.Checks[index].Refused != ""
}

// joinedChecks is what the constraints enforce together.
func joinedChecks(checks []DomainCheck) string {
	if len(checks) == 1 {
		return checks[0].Expression
	}
	expressions := make([]string, 0, len(checks))
	for _, check := range checks {
		expressions = append(expressions, "("+check.Expression+")")
	}
	return strings.Join(expressions, " AND ")
}

// ValidateDesiredDomain checks representation invariants: a base type is
// required, every CHECK has an expression, no two have one name, a server's
// answer is one for each of them or none, and every text is representable.
func ValidateDesiredDomain(v *DesiredDomain) error {
	if v == nil {
		return modelError(DomainKind, schemaext.Desired, fmt.Errorf("%w: nil domain declaration", schemaext.ErrInvalidValue))
	}
	if strings.TrimSpace(v.BaseType) == "" {
		return modelError(DomainKind, schemaext.Desired, fmt.Errorf("%w: a domain requires a base type", schemaext.ErrInvalidValue))
	}
	if err := validTexts("domain", "base type", v.BaseType, "collation", v.Collate, "default", v.Default,
		"default expression", v.DefaultExpr, "comment", v.Comment, "struct name", v.StructName); err != nil {
		return modelError(DomainKind, schemaext.Desired, err)
	}
	if err := validDeclaredChecks(v.Checks); err != nil {
		return modelError(DomainKind, schemaext.Desired, err)
	}
	if err := v.validNormalized(); err != nil {
		return modelError(DomainKind, schemaext.Desired, err)
	}
	return nil
}

// validDeclaredChecks refuses a CHECK without an expression, a name two of them
// have, and unrepresentable text.
func validDeclaredChecks(checks []DomainCheck) error {
	names := make(map[string]bool, len(checks))
	for _, check := range checks {
		if strings.TrimSpace(check.Expression) == "" {
			return fmt.Errorf("%w: a domain CHECK has an expression", schemaext.ErrInvalidValue)
		}
		if check.Name != "" && names[check.Name] {
			return fmt.Errorf("%w: two CHECK constraints of a domain are named %q", schemaext.ErrInvalidValue, check.Name)
		}
		names[check.Name] = true
		if err := validTexts("domain", "check name", check.Name, "check", check.Expression); err != nil {
			return err
		}
	}
	return nil
}

func (v *DesiredDomain) validNormalized() error {
	if v.Normalized == nil {
		return nil
	}
	answers := append(slices.Clone(v.Normalized.Checks), v.Normalized.Default)
	switch {
	case v.Normalized.Unanswered != "" && slices.ContainsFunc(answers, func(answer NormalizedExpression) bool { return answer != NormalizedExpression{} }):
		return fmt.Errorf("%w: a server that did not answer spelled a domain expression", schemaext.ErrInvalidValue)
	case v.Normalized.Unanswered == "" && len(v.Normalized.Checks) != len(v.Checks):
		return fmt.Errorf("%w: a server answers for each CHECK of a domain", schemaext.ErrInvalidValue)
	}
	for _, answer := range answers {
		if answer.SQL != "" && answer.Refused != "" {
			return fmt.Errorf("%w: a server spells a domain expression or refuses it", schemaext.ErrInvalidValue)
		}
		if err := validTexts("domain", "normalized expression", answer.SQL, "refusal", answer.Refused); err != nil {
			return err
		}
	}
	return validTexts("domain", "unanswered reason", v.Normalized.Unanswered)
}

// ValidateObservedDomain checks that an observation carries a base type, that
// every CHECK it names has a name and an expression, and that every text is
// representable.
func ValidateObservedDomain(v *ObservedDomain) error {
	if v == nil {
		return modelError(DomainKind, schemaext.Observed, fmt.Errorf("%w: nil domain observation", schemaext.ErrInvalidValue))
	}
	if strings.TrimSpace(v.BaseType) == "" {
		return modelError(DomainKind, schemaext.Observed, fmt.Errorf("%w: a domain observation requires a base type", schemaext.ErrInvalidValue))
	}
	if err := validTexts("domain", "base type", v.BaseType, "declared collation", v.Collate, "default", v.Default, "check", v.Check,
		"collation", v.Collation, "comment", v.Comment,
	); err != nil {
		return modelError(DomainKind, schemaext.Observed, err)
	}
	for _, check := range v.Checks {
		if strings.TrimSpace(check.Name) == "" || strings.TrimSpace(check.Expression) == "" {
			return modelError(DomainKind, schemaext.Observed,
				fmt.Errorf("%w: a domain CHECK has a name and an expression", schemaext.ErrInvalidValue))
		}
		if err := validTexts("domain", "check name", check.Name, "check expression", check.Expression); err != nil {
			return modelError(DomainKind, schemaext.Observed, err)
		}
	}
	return nil
}

// ComposeDeclaration combines identical declarations from independent sources.
// Source struct names and normalization probes do not change the declaration.
// Neither operand is mutated.
func (v *DesiredDomain) ComposeDeclaration(other schemaext.Value) (schemaext.Value, error) {
	if err := ValidateDesiredDomain(v); err != nil {
		return nil, err
	}
	right, ok := other.(*DesiredDomain)
	if !ok {
		return nil, fmt.Errorf("%w: incompatible domain declaration", schemaext.ErrInvalidValue)
	}
	if err := ValidateDesiredDomain(right); err != nil {
		return nil, err
	}
	compared := right.Copy()
	compared.StructName = v.StructName
	compared.Normalized = v.Normalized
	if !v.Equal(compared) {
		return nil, fmt.Errorf("%w: conflicting domain definitions", schemaext.ErrDuplicate)
	}
	return v.Copy(), nil
}
