package engine

import (
	"context"
	"errors"
	"fmt"
	"slices"

	"ptah.run/core/objectidentity"
	"ptah.run/core/ptaherr"
	"ptah.run/core/schemaext"
	"ptah.run/core/schemamodel"
	"ptah.run/core/schemapreparation"
)

// PrepareTables normalizes captured common representations through the selected
// target. Inputs must already carry target scope and its table identities. The
// runtime validates model registrations, clones both directions, and refuses
// missing services, incomplete replies, identity changes, stronger knowledge,
// and the kind of an index a table does not declare.
// Provider errors and cancellation expose no partial prepared result. A batch
// of no table is prepared complete without a service, so a target whose
// engine has no table, such as a document store, prepares a schema of its
// native objects.
func (r *Runtime) PrepareTables(ctx context.Context, request schemapreparation.Request) (schemapreparation.Result, error) {
	if err := schemaext.RequireRuntime(ctx, r); err != nil {
		return schemapreparation.Result{}, err
	}
	selected, found := r.lookup(request.Target)
	if !found {
		return schemapreparation.Result{}, fmt.Errorf("%w: %q", ptaherr.ErrUnsupportedDialect, request.Target)
	}
	if len(request.Tables) == 0 {
		return schemapreparation.Result{Complete: true}, nil
	}
	if selected.preparation == nil {
		return schemapreparation.Result{}, fmt.Errorf("%w: target %q has no table preparation service", ptaherr.ErrUnsupportedFeature, selected.name)
	}
	request.Target = selected.name
	request = request.Clone()
	for _, table := range request.Tables {
		if len(table.ResolvedFacets) != 0 {
			return schemapreparation.Result{}, fmt.Errorf("%w: preparation input already carries resolved facets", schemapreparation.ErrInvalid)
		}
		if len(table.IndexMethods) != 0 {
			return schemapreparation.Result{}, fmt.Errorf("%w: preparation input already states index kinds", schemapreparation.ErrInvalid)
		}
		if len(table.IndexNulls) != 0 {
			return schemapreparation.Result{}, fmt.Errorf("%w: preparation input already states index NULLS orders", schemapreparation.ErrInvalid)
		}
		if len(table.IndexConditions) != 0 {
			return schemapreparation.Result{}, fmt.Errorf("%w: preparation input already states index predicates", schemapreparation.ErrInvalid)
		}
		if len(table.InheritedCollations) != 0 || table.DefaultCollation != "" {
			return schemapreparation.Result{}, fmt.Errorf("%w: preparation input already states collations", schemapreparation.ErrInvalid)
		}
	}
	if err := r.validatePreparation(ctx, request); err != nil {
		return schemapreparation.Result{}, err
	}
	result, err := selected.preparation.PrepareTables(ctx, request.Clone())
	if err != nil {
		return schemapreparation.Result{}, err
	}
	if err := ctx.Err(); err != nil {
		return schemapreparation.Result{}, err
	}
	capture, err := schemapreparation.Accept(request, result)
	if err != nil {
		return schemapreparation.Result{}, err
	}
	for i := range capture.Prepared {
		for j, record := range capture.Prepared[i].ResolvedFacets {
			facets, err := r.snapshotResolvedFacets(ctx, selected.owner, record.Values)
			if err != nil {
				return schemapreparation.Result{}, err
			}
			capture.Prepared[i].ResolvedFacets[j].Values = facets
		}
	}
	prepared := request
	prepared.Tables = capture.Prepared
	if err := r.validatePreparation(ctx, prepared); err != nil {
		return schemapreparation.Result{}, err
	}
	return schemapreparation.Result{Complete: true, Tables: prepared.Tables}, nil
}

func (r *Runtime) validatePreparation(ctx context.Context, request schemapreparation.Request) error {
	seen := make(map[objectidentity.Key]bool)
	for _, table := range request.Tables {
		if table.Subject.Kind != objectidentity.KindTable || seen[table.Subject.Key()] || !table.Desired.HasTable() {
			return fmt.Errorf("%w: invalid or duplicate declared table", schemapreparation.ErrInvalid)
		}
		if _, err := objectidentity.Resolve(objectidentity.Reference{Kind: table.Subject.Kind, ID: table.Subject}, []objectidentity.ID{table.Subject}); err != nil {
			return err
		}
		seen[table.Subject.Key()] = true
		switch table.CurrentKnowledge.State {
		case schemaext.Complete:
			if !table.Current.HasTable() {
				return fmt.Errorf("%w: present table has no current capture", schemapreparation.ErrInvalid)
			}
		case schemaext.Absent, schemaext.Uninspected:
			if table.Current.HasTable() {
				return fmt.Errorf("%w: table existence contradicts its capture", schemapreparation.ErrInvalid)
			}
		default:
			return fmt.Errorf("%w: unsupported table existence knowledge", schemapreparation.ErrInvalid)
		}
		if err := r.validateCapturedTableModels(ctx, table.Desired, table.Current); err != nil {
			return err
		}
	}
	return ctx.Err()
}

func (r *Runtime) snapshotResolvedFacets(ctx context.Context, owner string, facets schemaext.Facets) (schemaext.Facets, error) {
	for _, kind := range facets.Kinds() {
		if !r.ownsCodec(owner, kind, schemaext.Desired) {
			return schemaext.Facets{}, fmt.Errorf("%w: preparation resolved a model outside its owner: %q", schemapreparation.ErrInvalid, kind)
		}
	}
	return r.codecs.SnapshotFacets(ctx, schemaext.Desired, facets)
}

// LowerDesired rewrites a whole desired schema through the selected target's
// lowering service, before comparison. A target without one, or a nil desired
// schema, returns request.Desired unchanged. The request is not cloned, so a
// service must not modify it. An unregistered target fails with
// [ptaherr.ErrUnsupportedDialect], and a nil result from a service with
// [schemapreparation.ErrInvalid].
func (r *Runtime) LowerDesired(ctx context.Context, request schemapreparation.LoweringRequest) (*schemamodel.Database, error) {
	if err := schemaext.RequireRuntime(ctx, r); err != nil {
		return nil, err
	}
	selected, found := r.lookup(request.Target)
	if !found {
		return nil, fmt.Errorf("%w: %q", ptaherr.ErrUnsupportedDialect, request.Target)
	}
	if selected.lowering == nil || request.Desired == nil {
		return request.Desired, nil
	}
	request.Target = selected.name
	lowered, err := selected.lowering.LowerDesired(ctx, request)
	if err != nil {
		return nil, err
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if lowered == nil {
		return nil, fmt.Errorf("%w: target %q lowered the desired schema to nothing", schemapreparation.ErrInvalid, selected.name)
	}
	return lowered, nil
}

// SpellDesired rewrites the values of a desired schema's common objects into
// the spelling the selected target's reader reports, through the target's
// spelling service, for a comparison to read; see [Target.Spelling]. A target
// without one, or a nil desired schema, returns request.Desired unchanged. The
// request is not cloned, so a service must not modify it. An unregistered
// target fails with [ptaherr.ErrUnsupportedDialect], and a nil result, or one
// that adds, drops or renames a view, materialized view, sequence or role, or
// adds or drops a grant, with [schemapreparation.ErrInvalid].
func (r *Runtime) SpellDesired(ctx context.Context, request schemapreparation.LoweringRequest) (*schemamodel.Database, error) {
	if err := schemaext.RequireRuntime(ctx, r); err != nil {
		return nil, err
	}
	selected, found := r.lookup(request.Target)
	if !found {
		return nil, fmt.Errorf("%w: %q", ptaherr.ErrUnsupportedDialect, request.Target)
	}
	if selected.spelling == nil || request.Desired == nil {
		return request.Desired, nil
	}
	request.Target = selected.name
	spelled, err := selected.spelling.LowerDesired(ctx, request)
	if err != nil {
		return nil, err
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if err := sameCommonObjects(request.Desired, spelled); err != nil {
		return nil, fmt.Errorf("%w: target %q %w", schemapreparation.ErrInvalid, selected.name, err)
	}
	return spelled, nil
}

// sameCommonObjects refuses a spelling that is not the declaration it spelled:
// the same views, materialized views, sequences and roles under the same names
// and in the same order, and as many grants and revocations.
func sameCommonObjects(declared, spelled *schemamodel.Database) error {
	if spelled == nil {
		return errors.New("spelled the desired schema as nothing")
	}
	names := func(count int, name func(int) string) []string {
		result := make([]string, count)
		for i := range result {
			result[i] = name(i)
		}
		return result
	}
	same := slices.Equal(names(len(declared.Views), func(i int) string { return declared.Views[i].Name }), names(len(spelled.Views), func(i int) string { return spelled.Views[i].Name })) &&
		slices.Equal(names(len(declared.MaterializedViews), func(i int) string { return declared.MaterializedViews[i].Name }),
			names(len(spelled.MaterializedViews), func(i int) string { return spelled.MaterializedViews[i].Name })) &&
		slices.Equal(names(len(declared.Sequences), func(i int) string { return declared.Sequences[i].QualifiedName() }),
			names(len(spelled.Sequences), func(i int) string { return spelled.Sequences[i].QualifiedName() })) &&
		slices.Equal(names(len(declared.Roles), func(i int) string { return declared.Roles[i].Name }), names(len(spelled.Roles), func(i int) string { return spelled.Roles[i].Name })) &&
		len(declared.Grants) == len(spelled.Grants) && len(declared.RevokedGrants) == len(spelled.RevokedGrants) &&
		len(declared.DeniedGrants) == len(spelled.DeniedGrants)
	if !same {
		return errors.New("changed which common objects the declaration holds")
	}
	return nil
}
