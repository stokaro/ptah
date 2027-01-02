package chdiff

import (
	"encoding/json"
	"fmt"

	"ptah.run/core/objectidentity"
	"ptah.run/core/schemaext"
	"ptah.run/dialect/clickhouse/chschema"
	"ptah.run/internal/wireshape"
)

// ViewSecurityKind identifies a change to the security clause of a view.
const ViewSecurityKind schemaext.Kind = "ptah.run/clickhouse/view-security-change"

// ViewSecurity captures a change of the `DEFINER ... SQL SECURITY` clause of a
// plain or materialized view. A nil Before is a view without a clause, and so
// is a nil After; both nil is not a change. The view's identity, body and
// lifecycle belong to the common view. Create one with [NewViewSecurity],
// which assesses it.
type ViewSecurity struct {
	Before *chschema.ObservedViewSecurity `json:"before"`
	After  *chschema.DesiredViewSecurity  `json:"after"`
	// Access is the owner's assessment of what the transition does to the
	// data the view lets an account read or write.
	Access schemaext.AccessEffect `json:"access"`
}

// NewViewSecurity returns the assessed transition of the security clause of a
// view of kind, which is objectidentity.KindView or objectidentity.KindMatView.
// The operands are not copied.
func NewViewSecurity(kind objectidentity.Kind, before *chschema.ObservedViewSecurity, after *chschema.DesiredViewSecurity) *ViewSecurity {
	return &ViewSecurity{Before: before, After: after, Access: assessViewSecurityAccess(kind, before, after)}
}

// assessViewSecurityAccess states what a transition does to the data the view
// gives access to.
//
// NONE checks no rights on what the view reads, so a change to it can only add
// access and a change from it can only take access away. A plain view under
// INVOKER, or without a clause, gives a reader nothing the reader's own rights
// do not, so moving it to a definer adds the definer's rights and moving it
// back takes them away. Everything else depends on what the accounts involved
// may do: another definer, and a materialized view without a clause, which runs
// with the rights of the account that inserts into its source.
func assessViewSecurityAccess(kind objectidentity.Kind, before *chschema.ObservedViewSecurity, after *chschema.DesiredViewSecurity) schemaext.AccessEffect {
	from, to := securityMode(kind, before == nil, func() string { return before.Mode }), securityMode(kind, after == nil, func() string { return after.Mode })
	switch {
	case from == to && from != chschema.SecurityDefiner:
		return schemaext.AccessEffect{Access: schemaext.AccessUnchanged, Reason: "the view runs with the same rights before and after the change"}
	case to == chschema.SecurityNone:
		return schemaext.AccessEffect{Access: schemaext.AccessWidens, Reason: "SQL SECURITY NONE stops checking the rights on what the view reads"}
	case from == chschema.SecurityNone:
		return schemaext.AccessEffect{Access: schemaext.AccessNarrows, Reason: "the view starts to check the rights on what it reads, which SQL SECURITY NONE does not"}
	case from == chschema.SecurityInvoker && to == chschema.SecurityDefiner:
		return schemaext.AccessEffect{Access: schemaext.AccessWidens, Reason: "readers of the view read its tables with the rights of the definer instead of their own"}
	case from == chschema.SecurityDefiner && to == chschema.SecurityInvoker:
		return schemaext.AccessEffect{Access: schemaext.AccessNarrows, Reason: "readers of the view read its tables with their own rights instead of the definer's"}
	}
	return schemaext.AccessEffect{Access: schemaext.AccessUnknown,
		Reason: "the view runs with the rights of another account, and whether that widens or narrows depends on what the two accounts may do"}
}

// securityMode is the mode a view of kind runs under. A plain view without a
// clause runs as INVOKER does; a materialized view without one runs under no
// mode a clause can state, for which it returns "".
func securityMode(kind objectidentity.Kind, absent bool, mode func() string) string {
	switch {
	case !absent:
		return mode()
	case kind == objectidentity.KindView:
		return chschema.SecurityInvoker
	}
	return ""
}

// Kind returns the owned change identity.
func (*ViewSecurity) Kind() schemaext.Kind { return ViewSecurityKind }

// AccessEffect returns the assessment the change carries.
func (v *ViewSecurity) AccessEffect() schemaext.AccessEffect {
	if v == nil {
		return schemaext.AccessEffect{}
	}
	return v.Access
}

// Effect reports that the change deletes no data. What it does to access is
// [ViewSecurity.AccessEffect].
func (v *ViewSecurity) Effect() schemaext.Effect {
	if v == nil {
		return schemaext.Effect{}
	}
	return schemaext.Effect{Impact: schemaext.Behavioral, Reason: "changing the security of a view changes whose rights it runs with; it deletes no data"}
}

// String describes the transition as the two clauses, such as
// "SQL SECURITY INVOKER -> DEFINER = `reporting` SQL SECURITY DEFINER", with
// `none` for a view without a clause.
func (v *ViewSecurity) String() string {
	before, after := "none", "none"
	if v != nil && v.Before != nil {
		before = v.Before.Clause()
	}
	if v != nil && v.After != nil {
		after = v.After.Clause()
	}
	return before + " -> " + after
}

// CloneChange returns independent operands. A nil receiver remains typed nil.
func (v *ViewSecurity) CloneChange() schemaext.ChangeValue { return v.Copy() }

// Copy is [ViewSecurity.CloneChange] without the interface: it shares no
// operand with v, and a nil receiver returns nil.
func (v *ViewSecurity) Copy() *ViewSecurity {
	if v == nil {
		return nil
	}
	return &ViewSecurity{Before: v.Before.Copy(), After: v.After.Copy(), Access: v.Access}
}

// ValidateViewSecurity requires at least one operand, validates each present
// one, and requires a valid access assessment. Invalid changes wrap
// schemaext.ErrInvalidValue.
func ValidateViewSecurity(v *ViewSecurity) error {
	if v == nil || v.Before == nil && v.After == nil {
		return fmt.Errorf("%w: a ClickHouse view security change requires a clause on at least one side", schemaext.ErrInvalidValue)
	}
	if v.Before != nil {
		if err := chschema.ValidateObservedViewSecurity(v.Before); err != nil {
			return err
		}
	}
	if v.After != nil {
		if err := chschema.ValidateDesiredViewSecurity(v.After); err != nil {
			return err
		}
	}
	if err := v.Access.Validate(); err != nil {
		return fmt.Errorf("ClickHouse view security change: %w", err)
	}
	return nil
}

// ViewSecurityCodecs returns the versioned view-security change codec. Each
// operand takes the strict wire form of its representation, and null for a view
// without a clause; a change with null on both sides is refused. Every refusal
// is a schemaext.InvalidModelError.
func ViewSecurityCodecs() []schemaext.Codec {
	return []schemaext.Codec{schemaext.ModelCodec[*ViewSecurity]{
		Prototype: &ViewSecurity{}, Representation: schemaext.Change, Version: 1,
		Definition: json.RawMessage(fmt.Sprintf(`{"operands":%s,"access":%s,`+
			`"before":"observed view security, or null for a view without a clause",`+
			`"after":"desired view security, or null for a view without a clause",`+
			`"constraint":"at least one side is non-null; access is required"}`, chschema.ViewSecurityWireDefinition(), schemaext.AccessEffectSchema())),
		Shape:    wireshape.Change(optionalSides("ClickHouse view security change", "access"), chschema.ViewSecurityCodecs()),
		Validate: ValidateViewSecurity,
		Clone:    (*ViewSecurity).Copy,
	}.Codec()}
}
