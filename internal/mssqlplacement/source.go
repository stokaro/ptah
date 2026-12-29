package mssqlplacement

import (
	"context"
	"fmt"

	"ptah.run/core/annotation"
	"ptah.run/core/ptaherr"
	"ptah.run/core/schemaext"
)

// The frontend's directives that take the `on` attribute.
const (
	tableDirective = "ptah:schema:table"
	indexDirective = "ptah:schema:index"
)

// attribute is the name of the attribute that places a table or an index.
const attribute = "on"

// Annotations is the owner's extension of the Go annotation frontend: the
// `on` attribute of the table and the index directives.
//
//	//ptah:schema:table name="orders" on="fg_hot"
//	//ptah:schema:index name="ix_orders_id" fields="id" on="ps_orders(id)"
//
// The value is a filegroup, or a partition scheme followed by its partition
// column in parentheses. A declaration is scoped to SQL Server, the one
// target that stores rows on a filegroup.
func Annotations() annotation.Extension {
	description := "SQL Server data space the rows are stored on: a filegroup, such as `fg_hot`, or a partition " +
		"scheme with its partition column, such as `ps_orders(id)`. Omitted stores them on the database's default filegroup."
	group := func(directive string) annotation.DirectiveAttributes {
		return annotation.DirectiveAttributes{
			Directive:  directive,
			Attributes: []annotation.Attribute{{Name: attribute, Value: "string", Description: description}},
			Decode: func(attributes map[string]string) (schemaext.Facets, error) {
				placement, err := Parse(attributes[attribute])
				if err != nil {
					return schemaext.Facets{}, &annotation.DeclarationError{Attribute: attribute, Err: err}
				}
				return Declared(placement)
			},
		}
	}
	return annotation.Extension{
		Owner:      Owner,
		Kinds:      []schemaext.Kind{Kind},
		Attributes: []annotation.DirectiveAttributes{group(tableDirective), group(indexDirective)},
		Coverage: annotation.Unlimited(func() (schemaext.Coverage, error) {
			return Coverage(schemaext.Desired, schemaext.Knowledge{State: schemaext.Complete}, nil)
		}),
		Encoder: annotationEncoder{},
		Encodes: []schemaext.Kind{Kind},
	}
}

// annotationEncoder writes a placement back as the `on` attribute of the
// table or index directive that holds it.
type annotationEncoder struct{}

// EncodeAnnotations writes one `on` attribute for each table and index
// declaration that holds a placement.
func (annotationEncoder) EncodeAnnotations(ctx context.Context, request annotation.EncodeRequest) (annotation.EncodeResult, error) {
	var result annotation.EncodeResult
	for _, slot := range request.Slots {
		if err := ctx.Err(); err != nil {
			return annotation.EncodeResult{}, err
		}
		if slot.Slot.Directive != tableDirective && slot.Slot.Directive != indexDirective {
			return annotation.EncodeResult{}, fmt.Errorf("%w: Go annotations write a SQL Server placement only on a table or an index",
				ptaherr.ErrUnsupportedFeature)
		}
		placement, declared, err := Of(slot.Facets)
		if err != nil {
			return annotation.EncodeResult{}, err
		}
		if !declared {
			continue
		}
		if err := placement.validateAnnotation(); err != nil {
			return annotation.EncodeResult{}, fmt.Errorf("%w: Go annotation: %w", ptaherr.ErrUnsupportedFeature, err)
		}
		result.Attributes = append(result.Attributes, annotation.SlotAttributes{Slot: slot.Slot,
			Attributes: []annotation.EncodedAttribute{{Name: attribute, Value: placement.Spelling()}}})
	}
	return result, ctx.Err()
}
