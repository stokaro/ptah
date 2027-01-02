package policycompare

import (
	"context"
	"fmt"
	"slices"

	"ptah.run/core/objectidentity"
	"ptah.run/core/schemaext"
	"ptah.run/feature/pgpolicy"
	"ptah.run/internal/facetindex"
)

// TableStateService compares the ENABLE and FORCE ROW LEVEL SECURITY switches
// of surviving tables. Its zero value is ready for concurrent use.
//
// The switches are independent flags of the table, so both are compared on
// every table. Where a source describes the switches, a table without the
// facet has both off: a description that declares no enablement for a table
// the server secures asks for row security to be disabled. A source that
// cannot describe them, and a read that did not report them, keep the switches
// the server holds, and so does a declaration that names the table's policies
// and not its switches (stokaro/ptah#2048). A table's creation
// carries its switches, and its removal takes them, so neither is a change
// here.
//
// FORCE survives DISABLE in PostgreSQL, so a table the server holds disabled
// but forced compares unequal to a declaration that enables it without FORCE,
// and the change carries both switches.
type TableStateService struct{}

// CompareFacets returns a complete comparison that retains every declaration.
// Unavailable current state for a surviving table whose switches the
// declaration names is undecided, never an empty successful diff. Inputs remain
// unchanged.
func (TableStateService) CompareFacets(ctx context.Context, request schemaext.FacetComparisonRequest) (schemaext.FacetComparisonResult, error) {
	if err := serviceOwner.Check(ctx, request.Target, "comparison"); err != nil {
		return schemaext.FacetComparisonResult{}, err
	}
	if !slices.Equal(request.Kinds, []schemaext.Kind{pgpolicy.TableStateKind}) {
		return schemaext.FacetComparisonResult{}, fmt.Errorf("%w: unsupported row-security facet comparison kinds", schemaext.ErrInvalidValue)
	}
	result := schemaext.FacetComparisonResult{Complete: true, Desired: request.Desired,
		Counts: []schemaext.ObjectCount{{Kind: pgpolicy.TableStateChangeKind}}}
	result.Desired.Records = slices.Clone(result.Desired.Records)
	indexed := facetindex.New(request)
	seen := make(map[objectidentity.Key]bool)
	for _, owner := range request.Owners {
		if err := ctx.Err(); err != nil {
			return schemaext.FacetComparisonResult{}, err
		}
		if owner.Subject.Kind != objectidentity.KindTable || owner.Subject.Name.Empty() || seen[owner.Subject.Key()] || (!owner.Desired && !owner.Current) {
			return schemaext.FacetComparisonResult{}, fmt.Errorf("%w: invalid or duplicate row-security table %s", schemaext.ErrInvalidValue, owner.Subject)
		}
		seen[owner.Subject.Key()] = true
		if !indexed.Includes(pgpolicy.TableStateKind, owner.Subject) {
			continue
		}
		if err := compareTableState(indexed, owner, &result); err != nil {
			return schemaext.FacetComparisonResult{}, err
		}
	}
	if err := ctx.Err(); err != nil {
		return schemaext.FacetComparisonResult{}, err
	}
	return result, nil
}

func compareTableState(request facetindex.Comparison, owner schemaext.ParentState, result *schemaext.FacetComparisonResult) error {
	desired, current, err := tableStateValues(request, owner.Subject)
	if err != nil {
		return err
	}
	if !owner.Desired || !owner.Current {
		return nil
	}
	desiredKnowledge := request.Desired.Coverage.Lookup(pgpolicy.TableStateKind, owner.Subject)
	if stateLimited(request.Desired.Coverage, owner.Subject) && (desired == nil || desiredKnowledge.State == schemaext.Unrepresentable) {
		undecidedState(result, owner.Subject, "the desired source could not describe this table's row-security switches")
		return nil
	}
	currentKnowledge := request.Current.Coverage.Lookup(pgpolicy.TableStateKind, owner.Subject)
	// A declaration that names the table's policies and not its switches
	// requests the owner's default, which keeps the switches the table has
	// (stokaro/ptah#2048). A switch declared elsewhere takes precedence.
	if desired == nil && desiredKnowledge.State == schemaext.Defaulted {
		return keepDefaultedState(request, owner.Subject, current, currentKnowledge, result)
	}
	// Switches nobody read are decided only where the declaration names
	// them; a table it leaves without the facet keeps what it has, as an
	// unread namespace plans no removal.
	if stateLimited(request.Current.Coverage, owner.Subject) || current == nil && unknown(currentKnowledge) {
		if desired != nil {
			undecidedState(result, owner.Subject, "this table's row-security switches were not read: "+currentKnowledge.Reason)
		}
		return nil
	}
	if desired == nil && unknown(desiredKnowledge) {
		// A source that cannot describe the switches keeps what the server
		// holds. A read that recorded none holds the default, which needs no
		// declaration to keep; adopting it would declare a value neither
		// side carried.
		if current == nil {
			return nil
		}
		return adoptTableState(request, result, owner.Subject, current)
	}
	appendTableStateChange(result, owner.Subject, desired, current)
	return nil
}

// appendTableStateChange compares known operands, treating an unset value
// as the default with both switches off.
func appendTableStateChange(result *schemaext.FacetComparisonResult, subject objectidentity.ID, desired *pgpolicy.DesiredTableState, current *pgpolicy.ObservedTableState) {
	if current == nil {
		current = &pgpolicy.ObservedTableState{}
	}
	if desired == nil {
		desired = &pgpolicy.DesiredTableState{}
	}
	countTableState(&result.Counts[0], desired.Enabled || desired.Forced, current.Enabled || current.Forced)
	if desired.Enabled == current.Enabled && desired.Forced == current.Forced {
		return
	}
	result.Changes = append(result.Changes, schemaext.FacetChange{Kind: pgpolicy.TableStateKind,
		Change: schemaext.ChangeRecord{Subject: subject, Value: &pgpolicy.TableStateChange{
			Before: current, After: desired, Access: pgpolicy.TableStateAccess(current, desired)}}})
}

// countTableState counts a compared table whose row-level security is on, by
// ENABLE or by FORCE, on either side: on both, it is one the two sides hold;
// switching it on adds one, switching it off removes one. A table with both
// switches off on both sides changes nothing and is not counted.
func countTableState(count *schemaext.ObjectCount, desired, current bool) {
	switch {
	case desired && current:
		count.Matched++
	case desired:
		count.Added++
	case current:
		count.Removed++
	}
}

// keepDefaultedState answers a declaration that requests the owner's default
// for a table's switches: the table keeps the switches it has, where they
// were read.
func keepDefaultedState(request facetindex.Comparison, subject objectidentity.ID, current *pgpolicy.ObservedTableState,
	currentKnowledge schemaext.Knowledge, result *schemaext.FacetComparisonResult,
) error {
	if stateLimited(request.Current.Coverage, subject) || current == nil && unknown(currentKnowledge) {
		return nil
	}
	if current == nil {
		current = &pgpolicy.ObservedTableState{}
	}
	if !current.Enabled {
		undecidedState(result, subject, "row-level security is off, so the declared policies do not filter rows. Declare ENABLE ROW LEVEL SECURITY to turn it on")
	}
	return adoptTableState(request, result, subject, current)
}

// adoptTableState keeps the switches the server holds in the effective
// declaration of a source that cannot describe them.
func adoptTableState(request facetindex.Comparison, result *schemaext.FacetComparisonResult, subject objectidentity.ID, current *pgpolicy.ObservedTableState) error {
	declared, err := current.Desired()
	if err != nil {
		return err
	}
	return request.Adopt(result, subject, declared)
}

func tableStateValues(request facetindex.Comparison, subject objectidentity.ID) (*pgpolicy.DesiredTableState, *pgpolicy.ObservedTableState, error) {
	desired, _, err := schemaext.FacetAs[*pgpolicy.DesiredTableState](request.DesiredValues(subject), pgpolicy.TableStateKind)
	if err != nil {
		return nil, nil, err
	}
	current, _, err := schemaext.FacetAs[*pgpolicy.ObservedTableState](request.CurrentValues(subject), pgpolicy.TableStateKind)
	if err != nil {
		return nil, nil, err
	}
	if desired != nil {
		if err := pgpolicy.ValidateDesiredTableState(desired); err != nil {
			return nil, nil, err
		}
	}
	if current != nil {
		if err := pgpolicy.ValidateObservedTableState(current); err != nil {
			return nil, nil, err
		}
	}
	return desired, current, nil
}

func stateLimited(coverage schemaext.Coverage, subject objectidentity.ID) bool {
	knowledge, found := coverage.SubjectKnowledge(pgpolicy.TableStateKind, subject)
	return found && unknown(knowledge)
}

func undecidedState(result *schemaext.FacetComparisonResult, subject objectidentity.ID, reason string) {
	result.Undecided = append(result.Undecided, schemaext.UndecidedChange{Kind: pgpolicy.TableStateKind, Subject: subject, Reason: reason})
}
