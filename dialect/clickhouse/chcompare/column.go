package chcompare

import (
	"context"
	"fmt"
	"slices"

	"ptah.run/core/objectidentity"
	"ptah.run/core/platform"
	"ptah.run/core/ptaherr"
	"ptah.run/core/schemaext"
	"ptah.run/dialect/clickhouse/chdiff"
	"ptah.run/dialect/clickhouse/chschema"
	"ptah.run/dialect/clickhouse/internal/chsql"
)

// ColumnService compares the CODEC and TTL of each column both sides have.
// A column without a [chschema.ColumnKind] value holds neither clause, so a
// clause the server holds and the declaration leaves out is a change that
// removes it, as a column comment is. That holds for a source that claims to
// state every column's clauses, as a SQL document does; under a source that
// makes no such claim, such as Go annotations, the declaration takes the
// clauses the server holds, so nothing changes and a rebuilt table keeps them.
// A codec compares by [chsql.SameCodec] and a TTL by [chsql.SameColumnTTL].
// Its zero value is ready for concurrent use.
type ColumnService struct{}

// CompareFacets returns the declared values unchanged, with one change per
// column whose clauses differ. It refuses another target, another kind and an
// owner that is not a column.
func (ColumnService) CompareFacets(ctx context.Context, request schemaext.FacetComparisonRequest) (schemaext.FacetComparisonResult, error) {
	if ctx == nil {
		return schemaext.FacetComparisonResult{}, fmt.Errorf("%w: comparison requires a context", schemaext.ErrInvalidValue)
	}
	if err := ctx.Err(); err != nil {
		return schemaext.FacetComparisonResult{}, err
	}
	if request.Target != platform.ClickHouse {
		return schemaext.FacetComparisonResult{}, fmt.Errorf("%w: ClickHouse column comparison on %q", ptaherr.ErrUnsupportedDialect, request.Target)
	}
	if !slices.Equal(request.Kinds, []schemaext.Kind{chschema.ColumnKind}) {
		return schemaext.FacetComparisonResult{}, fmt.Errorf("%w: unsupported ClickHouse column comparison kinds", schemaext.ErrInvalidValue)
	}
	result := schemaext.FacetComparisonResult{Complete: true, Desired: request.Desired}
	result.Desired.Records = slices.Clone(result.Desired.Records)
	for _, owner := range request.Owners {
		if owner.Subject.Kind != objectidentity.KindColumn {
			return schemaext.FacetComparisonResult{}, fmt.Errorf("%w: ClickHouse column storage attached to %s", schemaext.ErrInvalidValue, owner.Subject)
		}
		if !owner.Desired || !owner.Current {
			continue
		}
		declared, err := chschema.Column(values(request.Desired, owner.Subject))
		if err != nil {
			return schemaext.FacetComparisonResult{}, err
		}
		held, err := chschema.Column(values(request.Current, owner.Subject))
		if err != nil {
			return schemaext.FacetComparisonResult{}, err
		}
		if declared == (chschema.ColumnStorage{}) && !declaresColumns(request.Desired.Coverage, owner.Subject) {
			if held != (chschema.ColumnStorage{}) {
				facets, err := schemaext.NewFacets(&chschema.DesiredColumn{Codec: held.Codec, TTL: held.TTL})
				if err != nil {
					return schemaext.FacetComparisonResult{}, err
				}
				result.Desired.Records = append(result.Desired.Records, schemaext.FacetRecord{Subject: owner.Subject, Values: facets})
			}
			continue
		}
		if change := columnChange(declared, held); change != nil {
			result.Changes = append(result.Changes, schemaext.FacetChange{
				Kind: chschema.ColumnKind, Change: schemaext.ChangeRecord{Subject: owner.Subject, Value: change},
			})
		}
	}
	return result, ctx.Err()
}

// columnChange is the change from the held clauses to the declared ones, or
// nil when each declared clause is the one the server holds. A clause that
// does not change is written as declared on both sides, so the change names
// each side as its source spells it.
func columnChange(declared, held chschema.ColumnStorage) *chdiff.Column {
	change := &chdiff.Column{
		Before: chdiff.ColumnClauses{Codec: held.Codec, TTL: held.TTL},
		After:  chdiff.ColumnClauses{Codec: declared.Codec, TTL: declared.TTL},
	}
	if sameClause(declared.Codec, held.Codec, chsql.SameCodec) {
		change.After.Codec = held.Codec
	}
	if sameClause(declared.TTL, held.TTL, chsql.SameColumnTTL) {
		change.After.TTL = held.TTL
	}
	if !change.CodecChanges() && !change.TTLChanges() {
		return nil
	}
	if !change.CodecChanges() {
		change.Before.Codec, change.After.Codec = declared.Codec, declared.Codec
	}
	if !change.TTLChanges() {
		change.Before.TTL, change.After.TTL = declared.TTL, declared.TTL
	}
	return change
}

// declaresColumns reports whether the declaration claims to state the clauses
// of the column, so a clause it leaves out is one the column does not have.
func declaresColumns(coverage schemaext.Coverage, subject objectidentity.ID) bool {
	switch coverage.Lookup(chschema.ColumnKind, subject).State {
	case schemaext.Complete, schemaext.Absent, schemaext.Defaulted:
		return true
	}
	return false
}

// sameClause reports whether a declared clause is the one the server holds:
// both absent, or both present and the same by same.
func sameClause(declared, held string, same func(declared, held string) bool) bool {
	if declared == "" || held == "" {
		return declared == held
	}
	return same(declared, held)
}
