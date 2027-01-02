package pgaggregatesource

import (
	"context"
	"fmt"
	"slices"

	"ptah.run/core/annotation"
	"ptah.run/core/ptaherr"
	"ptah.run/core/schemaext"
	"ptah.run/feature/pgaggregate"
	"ptah.run/internal/dialectscope"
)

// Directive is the Go annotation that declares an aggregate.
const Directive = "ptah:schema:aggregate"

// Annotations reads and writes the aggregate directive. A Go annotation source
// describes every aggregate, so one it leaves out is dropped.
func Annotations() annotation.Extension {
	return annotation.Extension{Owner: pgaggregate.Owner, Kinds: []schemaext.Kind{pgaggregate.Kind},
		Directives: []annotation.Directive{directive()}, Decode: decodeAnnotation, Coverage: annotation.Unlimited(complete),
		Encoder: annotations{}, Retainer: annotations{}, Encodes: []schemaext.Kind{pgaggregate.Kind}}
}

func directive() annotation.Directive {
	attributes := []annotation.Attribute{
		{Name: "name", Description: "Aggregate name.", Value: "string", Required: true},
		{Name: "schema", Description: "Schema of the aggregate.", Value: "string"},
		{Name: "params", Description: "Argument list, such as `x double precision`; omitted for an aggregate over no argument. An ordered-set aggregate writes ORDER BY in it.", Value: "string"},
	}
	for _, option := range options {
		attributes = append(attributes, annotation.Attribute{Name: option.name, Description: option.description, Value: annotationValue(option),
			Boolean: option.value == flagValue, Required: option.name == "state_func" || option.name == "state_type"})
	}
	return annotation.Directive{Name: Directive, Description: "Declares a user-defined aggregate on PostgreSQL and YugabyteDB.",
		Scopes: []annotation.Scope{annotation.ScopeStruct},
		Attributes: append(attributes,
			annotation.Attribute{Name: "comment", Description: "Aggregate comment.", Value: "string"},
			annotation.Attribute{Name: "dialects", Description: "Comma-separated target dialects for this declaration.", Value: "list"})}
}

func annotationValue(option option) string {
	if option.value == flagValue {
		return "boolean"
	}
	return "string"
}

func decodeAnnotation(declaration annotation.Declaration) ([]annotation.Contribution, error) {
	object, err := annotationObject(declaration)
	if err != nil {
		return nil, &annotation.DeclarationError{Declaration: declaration, Err: err}
	}
	return []annotation.Contribution{{Object: &object, Source: declaration, Label: "aggregate " + pgaggregate.Name(object.Ref)}}, nil
}

func annotationObject(declaration annotation.Declaration) (schemaext.Object, error) {
	if declaration.Directive != Directive {
		return schemaext.Object{}, fmt.Errorf("%w: unexpected aggregate directive %q", schemaext.ErrInvalidValue, declaration.Directive)
	}
	attributes := declaration.Attributes
	targets := declaration.Targets
	if raw, present := attributes["dialects"]; present {
		var err error
		if targets, err = dialectscope.Parse(raw); err != nil {
			return schemaext.Object{}, fmt.Errorf("dialects: %w", err)
		}
	}
	schema, name, err := annotation.QualifiedName(attributes["schema"], attributes["name"])
	if err != nil {
		return schemaext.Object{}, err
	}
	return declare(schema, name, attributes["params"], attributes["comment"], declaration.Struct, attributes, targets)
}

// annotations writes aggregates as directives and finds the ones a document
// holds already.
type annotations struct{}

// EncodeAnnotations writes one directive for each aggregate. A read that did
// not describe every aggregate is refused: the directive has no way to say so,
// and a document that leaves one out asks for its drop.
func (annotations) EncodeAnnotations(ctx context.Context, request annotation.EncodeRequest) (annotation.EncodeResult, error) {
	if ctx == nil {
		return annotation.EncodeResult{}, fmt.Errorf("%w: aggregate export requires a context", schemaext.ErrInvalidValue)
	}
	if err := requireComplete(request.Coverage, "Go annotations"); err != nil {
		return annotation.EncodeResult{}, err
	}
	objects := slices.Clone(request.Objects)
	slices.SortFunc(objects, func(a, b schemaext.Object) int { return schemaext.CompareRefs(a.Ref, b.Ref) })
	var result annotation.EncodeResult
	for _, object := range objects {
		if err := ctx.Err(); err != nil {
			return annotation.EncodeResult{}, err
		}
		declared, err := declaredValue(object)
		if err != nil {
			return annotation.EncodeResult{}, err
		}
		attributes := []annotation.EncodedAttribute{{Name: "name", Value: object.Ref.Name.Source}}
		add := func(name, text string, set bool) {
			if set {
				attributes = append(attributes, annotation.EncodedAttribute{Name: name, Value: text})
			}
		}
		add("schema", object.Ref.Schema.Authored(), object.Ref.Schema.Authored() != "")
		add("params", declared.Arguments, declared.Arguments != "")
		for _, option := range options {
			text, set := option.written(&declared.Definition)
			add(option.name, text, set)
		}
		add("comment", declared.Comment, declared.Comment != "")
		encoded := annotation.EncodedDirective{Directive: Directive, Placement: annotation.AfterViews, Attributes: attributes}
		if !ownTargets(object.Targets) {
			encoded.Targets = slices.Clone(object.Targets)
		}
		result.Directives = append(result.Directives, encoded)
	}
	return result, ctx.Err()
}

// RetainAnnotations reports the declarations an export keeps: those whose
// aggregate the exported schema holds unchanged.
func (annotations) RetainAnnotations(ctx context.Context, request annotation.RetentionRequest) ([]bool, error) {
	if ctx == nil {
		return nil, fmt.Errorf("%w: aggregate retention requires a context", schemaext.ErrInvalidValue)
	}
	kept := make([]bool, len(request.Declarations))
	for i, declaration := range request.Declarations {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		expected, err := annotationObject(declaration)
		if err != nil {
			return nil, err
		}
		actual, found, err := request.Objects.Get(expected.Ref)
		if err != nil {
			return nil, err
		}
		kept[i] = found && expected.Value.Equal(actual.Value) && slices.Equal(expected.Targets, actual.Targets)
	}
	return kept, ctx.Err()
}

// declaredValue is the declaration of an object, without the Go struct it was
// read from.
func declaredValue(object schemaext.Object) (*pgaggregate.Desired, error) {
	declared, ok := object.Value.(*pgaggregate.Desired)
	if !ok {
		return nil, fmt.Errorf("%w: a source writes declared aggregates, not %T", schemaext.ErrInvalidValue, object.Value)
	}
	if err := pgaggregate.ValidateDesired(declared); err != nil {
		return nil, err
	}
	return declared, pgaggregate.ValidateRef(object.Ref)
}

// requireComplete refuses to write a schema whose aggregates were not all
// read into a format that cannot say so.
func requireComplete(known schemaext.Coverage, format string) error {
	for _, record := range known.SelectKinds([]schemaext.Kind{pgaggregate.Kind}).KindRecords() {
		if state := record.Knowledge.Unscoped(); state.State != schemaext.Complete {
			return fmt.Errorf("%w: %s cannot say that the aggregates were not read: %s", ptaherr.ErrUnsupportedFeature, format, state.Reason)
		}
	}
	return nil
}
