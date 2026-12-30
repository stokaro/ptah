package pgobjects

import (
	"context"
	"fmt"
	"slices"
	"strings"

	"ptah.run/core/annotation"
	"ptah.run/core/platform"
	"ptah.run/core/ptaherr"
	"ptah.run/core/schemaext"
	"ptah.run/internal/dialectscope"
	"ptah.run/internal/tableref"
)

const collationDirective = "ptah:schema:collation"

// Annotations keeps the collation declaration beside the range, domain or
// table whose exported Go annotations refer to it.
func Annotations() annotation.Extension {
	return annotation.Extension{
		Owner: Owner,
		Kinds: []schemaext.Kind{Kind},
		Directives: []annotation.Directive{{
			Name: collationDirective, Description: "Declares a PostgreSQL collation.",
			Scopes: []annotation.Scope{annotation.ScopeStruct},
			Attributes: []annotation.Attribute{
				{Name: "name", Description: "Collation name.", Value: "string", Required: true},
				{Name: "schema", Description: "Target schema/namespace.", Value: "string"},
				{Name: "provider", Description: "Collation provider. PostgreSQL supports libc, icu and builtin.", Value: "string"},
				{Name: "locale", Description: "Locale for sorting and character classification.", Value: "string", AllowEmpty: true},
				{Name: "lc_collate", Description: "Locale for sorting.", Value: "string", AllowEmpty: true},
				{Name: "lc_ctype", Description: "Locale for character classification.", Value: "string", AllowEmpty: true},
				{Name: "deterministic", Description: "Use byte comparisons to break ties.", Value: "boolean", Boolean: true},
				{Name: "rules", Description: "ICU collation rules.", Value: "string", AllowEmpty: true},
				{Name: "dialects", Description: "Comma-separated target dialects for this declaration.", Value: "list"},
			}}},
		Decode:   decodeCollation,
		Coverage: annotation.Unlimited(func() (schemaext.Coverage, error) { return Coverage(schemaext.Desired) }),
		Encoder:  collationAnnotations{}, Retainer: collationAnnotations{}, Encodes: []schemaext.Kind{Kind},
	}
}

func decodeCollation(declaration annotation.Declaration) ([]annotation.Contribution, error) {
	object, err := collationObject(declaration)
	if err != nil {
		return nil, &annotation.DeclarationError{Declaration: declaration, Err: err}
	}
	return []annotation.Contribution{{Object: &object, Source: declaration, Targets: object.Targets, Label: object.Ref.Name.Source}}, nil
}

func collationObject(declaration annotation.Declaration) (schemaext.Object, error) {
	if declaration.Directive != collationDirective {
		return schemaext.Object{}, fmt.Errorf("%w: unexpected collation directive %q", schemaext.ErrInvalidValue, declaration.Directive)
	}
	attrs := declaration.Attributes
	schema, name, err := annotation.QualifiedName(attrs["schema"], attrs["name"])
	if err != nil {
		return schemaext.Object{}, err
	}
	targets := declaration.Targets
	if raw, ok := attrs["dialects"]; ok {
		targets, err = dialectscope.Parse(raw)
		if err != nil {
			return schemaext.Object{}, err
		}
	}
	for _, target := range targets {
		if target != platform.Postgres {
			return schemaext.Object{}, fmt.Errorf("%w: collation requires a PostgreSQL target, got %q", ptaherr.ErrUnsupportedFeature, target)
		}
	}
	d := &Definition{Class: Collation, Name: name, Schema: schema}
	for k, v := range attrs {
		switch k {
		case "name", "schema", "dialects":
			continue
		case "provider":
			v = strings.ToLower(v)
		}
		d.Options = append(d.Options, k+"="+v)
	}
	object, err := d.Object()
	object.Targets = slices.Clone(targets)
	return object, err
}

type collationAnnotations struct{}

func (collationAnnotations) EncodeAnnotations(ctx context.Context, request annotation.EncodeRequest) (annotation.EncodeResult, error) {
	for _, record := range request.Coverage.KindRecords() {
		if record.Knowledge.Unscoped().State != schemaext.Complete {
			return annotation.EncodeResult{}, fmt.Errorf("%w: Go annotations cannot preserve partial PostgreSQL database object coverage", ptaherr.ErrUnsupportedFeature)
		}
	}
	for _, record := range request.Coverage.SubjectRecords() {
		if record.Knowledge.State != schemaext.Complete && record.Knowledge.State != schemaext.Absent {
			return annotation.EncodeResult{}, fmt.Errorf("%w: Go annotations cannot preserve coverage of %s", ptaherr.ErrUnsupportedFeature, record.Subject)
		}
	}
	var result annotation.EncodeResult
	for _, o := range request.Objects {
		if err := ctx.Err(); err != nil {
			return annotation.EncodeResult{}, err
		}
		directive, err := encodeCollation(o)
		if err != nil {
			return annotation.EncodeResult{}, err
		}
		result.Directives = append(result.Directives, directive)
	}
	return result, nil
}

// The owner shares one kind across database objects. An encoder that skipped
// the other classes would let a partial export pass as a complete schema.
func encodeCollation(o schemaext.Object) (annotation.EncodedDirective, error) {
	d, ok := o.Value.(*Definition)
	if !ok || d == nil || d.Class != Collation {
		return annotation.EncodedDirective{}, fmt.Errorf("%w: Go annotations cannot represent feature object %s with value %T", ptaherr.ErrUnsupportedFeature, o.Ref, o.Value)
	}
	if err := d.Validate(); err != nil {
		return annotation.EncodedDirective{}, err
	}
	attrs := []annotation.EncodedAttribute{{Name: "name", Value: tableref.CanonicalExact("", d.Name)}}
	if d.Schema != "" {
		attrs = append(attrs, annotation.EncodedAttribute{Name: "schema", Value: tableref.CanonicalExact("", d.Schema)})
	}
	for _, option := range d.Options {
		k, v, _ := strings.Cut(option, "=")
		attrs = append(attrs, annotation.EncodedAttribute{Name: k, Value: v})
	}
	return annotation.EncodedDirective{Directive: collationDirective, Placement: annotation.AfterSchemas, Attributes: attrs, Targets: slices.Clone(o.Targets)}, nil
}

func (collationAnnotations) RetainAnnotations(ctx context.Context, request annotation.RetentionRequest) ([]bool, error) {
	retained := make([]bool, len(request.Declarations))
	for i, declaration := range request.Declarations {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		expected, err := collationObject(declaration)
		if err != nil {
			return nil, err
		}
		actual, ok, err := request.Objects.Get(expected.Ref)
		if err != nil {
			return nil, err
		}
		retained[i] = ok && expected.Value.Equal(actual.Value) && slices.Equal(expected.Targets, actual.Targets)
	}
	return retained, nil
}
