package chsource

import (
	"context"
	"fmt"

	"ptah.run/core/hclext"
	"ptah.run/core/ptaherr"
	"ptah.run/core/schemaext"
	"ptah.run/dialect/clickhouse/chschema"
	"ptah.run/internal/chpolicysource"
	"ptah.run/internal/chstated"
)

// HCL contributes ClickHouse row_policy blocks, materialized view refresh
// schedules, and a column's `codec` and `ttl`. Row policies use the same
// attributes and target scope as YAML. Omitted and empty refresh values
// declare an insert-maintained view. The schedule grammar and target scope
// match Go annotations and YAML. Export refuses an uncaptured schedule rather
// than declaring it absent. Row policies a read was refused are left out, and
// the document's `ptah:not-described policy` header says so, which keeps a
// plan from the document off the server's policies; a single policy the read
// could not describe is named in the header and left out.
//
// A column's `codec` is the list inside CODEC(...) and its `ttl` the
// expression after TTL, each an sql() call or a string, bound to the
// clickhouse target as a SQL document binds them. The document states every
// column's clauses, as a SQL document does, so a column written without one
// declares that it has none, and a plan removes a clause the server holds.
// The attributes sit on the reader's own column block, where the writer
// writes them back after the column's comment.
func HCL() hclext.Extension {
	return hclext.Extension{
		Owner: chschema.Owner, Kinds: []schemaext.Kind{chschema.RefreshKind, chschema.RowPolicyKind, chschema.ColumnKind},
		Blocks: []hclext.Block{{Site: hclext.MaterializedViewAttributes, Type: "materialized",
			Attributes: []hclext.Attribute{{Name: "refresh", Kind: hclext.String}}}, rowPolicyHCLBlock(), columnHCLBlock()},
		Decoder: hclSource{}, Encoder: hclSource{},
		Coverage: func(hclext.CoverageRequest) (schemaext.Coverage, error) { return columnStatedCoverage() },
	}
}

type hclSource struct{}

// DecodeHCL collects policies, attaches schedules to materialized views, and
// attaches storage clauses to columns.
func (hclSource) DecodeHCL(ctx context.Context, request hclext.Request) (hclext.Result, error) {
	result := hclext.Result{Declarations: make([]hclext.Declaration, len(request.Claims))}
	var collector chpolicysource.Collector
	for i, claim := range request.Claims {
		if err := ctx.Err(); err != nil {
			return hclext.Result{}, err
		}
		if claim.Block == "row_policy" {
			declaration, err := decodeHCLRowPolicy(claim, &collector)
			if err != nil {
				return hclext.Result{}, &hclext.ClaimError{Claim: i, Err: err}
			}
			result.Declarations[i] = declaration
			continue
		}
		if claim.Site == hclext.ColumnAttributes {
			facets, err := decodeHCLColumn(claim)
			if err != nil {
				return hclext.Result{}, &hclext.ClaimError{Claim: i, Err: err}
			}
			result.Declarations[i].Facets = facets
			continue
		}
		facets, err := RefreshFacets(claim.Attributes["refresh"].Text)
		if err != nil {
			return hclext.Result{}, &hclext.ClaimError{Claim: i, Err: err}
		}
		result.Declarations[i].Facets = facets
	}
	return result, nil
}

// EncodeHCL writes policies, schedules and column storage clauses through
// the shared HCL writer.
func (hclSource) EncodeHCL(ctx context.Context, request hclext.EncodeRequest) (hclext.EncodeResult, error) {
	if err := chstated.RequireSchedules(request.Coverage, "an HCL schema"); err != nil {
		return hclext.EncodeResult{}, err
	}
	if err := chstated.RequireIndexes(request.Coverage, "an HCL schema"); err != nil {
		return hclext.EncodeResult{}, err
	}
	if err := chpolicysource.RequireRecorded(request.Coverage, request.NotDescribed); err != nil {
		return hclext.EncodeResult{}, err
	}
	if len(request.Tables)+len(request.Indexes)+len(request.Keys)+len(request.Routines) > 0 {
		return hclext.EncodeResult{}, fmt.Errorf("%w: an HCL refresh schedule belongs to a materialized view", ptaherr.ErrUnsupportedFeature)
	}
	columns, err := encodeHCLColumns(request.Columns)
	if err != nil {
		return hclext.EncodeResult{}, err
	}
	result := hclext.EncodeResult{Attributes: columns}
	// A policy the read could not describe has no block to declare it, as it
	// has no statement in a SQL export; the header says which are left out.
	for _, record := range chpolicysource.Undescribed(request.Coverage) {
		result.Header = append(result.Header, fmt.Sprintf("%s was not described (%s), and no block declares it", record.Subject, record.Knowledge.Reason))
	}
	for _, object := range request.Objects {
		if err := ctx.Err(); err != nil {
			return hclext.EncodeResult{}, err
		}
		block, err := encodeHCLRowPolicy(object)
		if err != nil {
			return hclext.EncodeResult{}, err
		}
		result.Blocks = append(result.Blocks, block)
	}
	for _, slot := range request.MaterializedViews {
		if err := ctx.Err(); err != nil {
			return hclext.EncodeResult{}, err
		}
		schedule, _, err := schemaext.FacetAs[*chschema.DesiredRefresh](slot.Facets, chschema.RefreshKind)
		if err == nil {
			err = chschema.ValidateDesiredRefresh(schedule)
		}
		if err != nil {
			return hclext.EncodeResult{}, fmt.Errorf("materialized view %q: %w", slot.Slot.Name, err)
		}
		result.Attributes = append(result.Attributes, hclext.SlotAttributes{Slot: slot.Slot,
			Attributes: []hclext.EncodedAttribute{{Name: "refresh", Value: hclext.Value{Kind: hclext.String, Text: schedule.Clause()}}}})
	}
	return result, nil
}
