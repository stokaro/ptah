package pgtablesource

import (
	"context"
	"fmt"

	"ptah.run/core/hclext"
	"ptah.run/core/ptaherr"
	"ptah.run/core/schemaext"
	"ptah.run/dialect/postgres/pgtable"
	"ptah.run/internal/pgsettings"
)

// HCL reads and writes PostgreSQL table persistence, partition keys, storage
// parameters, access methods and replica identity from typed HCL values.
func HCL() hclext.Extension {
	return hclext.Extension{Owner: pgtable.Owner, Kinds: append([]schemaext.Kind{pgtable.PersistenceKind, pgtable.PartitionKind, pgtable.PartitionMemberKind}, pgsettings.Kinds()...),
		Blocks: []hclext.Block{{Type: "table", Site: hclext.TableAttributes, Attributes: []hclext.Attribute{{Name: "unlogged", Kind: hclext.Bool}, {Name: pgsettings.Access, Kind: hclext.Text},
			{Name: pgsettings.Replica, Kind: hclext.Text}}}, partitionBlock(), memberBlock(), pgsettings.StorageBlock()},
		Decoder: hclCodec{}, Encoder: hclCodec{}, Coverage: func(hclext.CoverageRequest) (schemaext.Coverage, error) {
			coverage, err := Coverage()
			if err != nil {
				return coverage, err
			}
			settings, err := pgsettings.Coverage(schemaext.Desired)
			if err != nil {
				return coverage, err
			}
			return coverage.Combine(settings)
		}}
}

type hclCodec struct{}

func (hclCodec) DecodeHCL(ctx context.Context, request hclext.Request) (hclext.Result, error) {
	if ctx == nil {
		return hclext.Result{}, fmt.Errorf("%w: table persistence HCL requires a context", schemaext.ErrInvalidValue)
	}
	result := hclext.Result{Declarations: make([]hclext.Declaration, len(request.Claims))}
	for i, claim := range request.Claims {
		if err := ctx.Err(); err != nil {
			return hclext.Result{}, err
		}
		if claim.Block == "partition" && claim.Site == hclext.TopLevel {
			member, err := hclMember(claim)
			if err != nil {
				return hclext.Result{}, &hclext.ClaimError{Claim: i, Err: err}
			}
			result.Declarations[i].TableSetting = member
			continue
		}
		facets, err := hclPersistence(claim)
		if err != nil {
			return hclext.Result{}, &hclext.ClaimError{Claim: i, Err: err}
		}
		result.Declarations[i].Facets = facets
	}
	if err := ctx.Err(); err != nil {
		return hclext.Result{}, err
	}
	return result, nil
}

func hclPersistence(claim hclext.Claim) (schemaext.Facets, error) {
	if claim.Block == "partition" {
		return hclPartition(claim)
	}
	if claim.Block == pgsettings.Storage {
		return pgsettings.DecodeHCL(claim)
	}
	if claim.Block != "table" || claim.Table == nil {
		return schemaext.Facets{}, fmt.Errorf("%w: persistence requires a table claim", schemaext.ErrInvalidValue)
	}
	for name, value := range claim.Attributes {
		if name == pgsettings.Replica || name == pgsettings.Access {
			continue
		}
		if name != "unlogged" || value.Kind != hclext.Bool {
			return schemaext.Facets{}, fmt.Errorf("%w: table persistence requires a boolean unlogged attribute, got %q", schemaext.ErrInvalidValue, name)
		}
	}
	settings, err := pgsettings.DecodeHCL(claim)
	if err != nil {
		return schemaext.Facets{}, err
	}
	value, present := claim.Attributes["unlogged"]
	if !present {
		return settings, nil
	}
	return settings.With(&pgtable.DesiredPersistence{Unlogged: value.Bool})
}

func (hclCodec) EncodeHCL(ctx context.Context, request hclext.EncodeRequest) (hclext.EncodeResult, error) {
	if ctx == nil {
		return hclext.EncodeResult{}, fmt.Errorf("%w: table persistence HCL requires a context", schemaext.ErrInvalidValue)
	}
	if err := exportCoverage(request.Coverage); err != nil {
		return hclext.EncodeResult{}, err
	}
	result, err := pgsettings.EncodeHCL(ctx, request)
	if err != nil {
		return result, err
	}
	// One encoder may return each table slot only once. A table can have
	// settings, persistence and a partition parent at the same time.
	slots := make(map[hclext.Slot]int, len(result.Attributes))
	for i, attr := range result.Attributes {
		slots[attr.Slot] = i
	}
	for _, table := range request.Tables {
		if err := ctx.Err(); err != nil {
			return hclext.EncodeResult{}, err
		}
		partition, err := encodePartition(table)
		if err != nil {
			return hclext.EncodeResult{}, err
		}
		if partition != nil {
			result.Blocks = append(result.Blocks, *partition)
		}
		if err := encodeTableAttributes(&result, slots, table); err != nil {
			return hclext.EncodeResult{}, err
		}
	}
	if err := ctx.Err(); err != nil {
		return hclext.EncodeResult{}, err
	}
	return result, nil
}

func exportCoverage(coverage schemaext.Coverage) error {
	for _, record := range coverage.SubjectRecords() {
		if (record.Kind == pgtable.PersistenceKind || record.Kind == pgtable.PartitionKind) && (record.Knowledge.State == schemaext.Uninspected || record.Knowledge.State == schemaext.Unrepresentable) {
			return fmt.Errorf("%w: table %s %s cannot be exported without losing its coverage: %s", ptaherr.ErrUnsupportedFeature, record.Subject, record.Kind, record.Knowledge.Reason)
		}
	}
	for _, record := range coverage.KindRecords() {
		if (record.Model.Kind == pgtable.PersistenceKind || record.Model.Kind == pgtable.PartitionKind) && record.Knowledge.Unscoped().State == schemaext.Unrepresentable {
			return fmt.Errorf("%w: table %s cannot be exported without losing its coverage: %s", ptaherr.ErrUnsupportedFeature, record.Model.Kind, record.Knowledge.Unscoped().Reason)
		}
	}
	return nil
}

func encodeTableAttributes(result *hclext.EncodeResult, slots map[hclext.Slot]int, table hclext.TableFacets) error {
	value, persistence, err := pgtable.PersistenceOf(table.Facets)
	if err != nil {
		return err
	}
	_, member, err := pgtable.PartitionMemberOf(table.Facets)
	if err != nil {
		return err
	}
	if !persistence && !member {
		return nil
	}
	slot := hclext.Slot{Kind: hclext.SlotTable, Table: table.Table}
	i, found := slots[slot]
	if !found {
		i = len(result.Attributes)
		result.Attributes = append(result.Attributes, hclext.SlotAttributes{Slot: slot})
		slots[slot] = i
	}
	entry := &result.Attributes[i]
	if persistence {
		entry.Attributes = append(entry.Attributes, hclext.EncodedAttribute{Name: "unlogged", Value: hclext.Value{Kind: hclext.Bool, Bool: value.Unlogged}})
	}
	if member {
		// The decoder accepts an explicit range. The table block the writer
		// emits for an inspected child cannot express the parent or its bound.
		entry.Losses = append(entry.Losses, fmt.Sprintf("feature facet %s is not represented in HCL", pgtable.PartitionMemberKind))
	}
	return nil
}
