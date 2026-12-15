package mssqlkey

import (
	"context"
	"fmt"

	"ptah.run/core/hclext"
	"ptah.run/core/platform"
	"ptah.run/core/schemaext"
)

const nonclusteredAttr = "nonclustered"

func hclExtension() hclext.Extension {
	extension := hclext.Extension{Owner: owner, Kinds: []schemaext.Kind{Kind}, Decoder: service{}, Encoder: service{}}
	for _, block := range []string{"primary_key", "unique", "constraint"} {
		extension.Blocks = append(extension.Blocks, hclext.Block{
			Type: block, Site: hclext.KeyAttributes, Dialects: []string{platform.SQLServer}, Unscoped: true,
			Attributes: []hclext.Attribute{{Name: nonclusteredAttr, Kind: hclext.Bool}},
		})
	}
	return extension
}

func (service) DecodeHCL(ctx context.Context, request hclext.Request) (hclext.Result, error) {
	declarations := make([]hclext.Declaration, len(request.Claims))
	for i, claim := range request.Claims {
		if err := ctx.Err(); err != nil {
			return hclext.Result{}, err
		}
		value, found := claim.Attributes[nonclusteredAttr]
		if !found {
			continue
		}
		if claim.Key == nil || (claim.Key.Type != "PRIMARY KEY" && claim.Key.Type != "UNIQUE") {
			return hclext.Result{}, &hclext.ClaimError{Claim: i, Err: fmt.Errorf("nonclustered is only available on a primary key or UNIQUE constraint")}
		}
		layout := Clustered
		if value.Bool {
			layout = Nonclustered
		}
		declarations[i].Facets = Facets(layout)
	}
	return hclext.Result{Declarations: declarations}, ctx.Err()
}

func (service) EncodeHCL(ctx context.Context, request hclext.EncodeRequest) (hclext.EncodeResult, error) {
	var result hclext.EncodeResult
	for _, key := range request.Keys {
		if err := ctx.Err(); err != nil {
			return hclext.EncodeResult{}, err
		}
		layout, err := Layout(key.Facets)
		if err != nil {
			return hclext.EncodeResult{}, err
		}
		if layout != "" {
			result.Attributes = append(result.Attributes, hclext.SlotAttributes{
				Slot: key.Slot, Attributes: []hclext.EncodedAttribute{{
					Name: nonclusteredAttr, Value: hclext.Value{Kind: hclext.Bool, Bool: layout == Nonclustered},
				}},
			})
		}
	}
	return result, ctx.Err()
}
