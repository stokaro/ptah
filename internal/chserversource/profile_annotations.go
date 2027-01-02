package chserversource

import (
	"context"
	"fmt"
	"slices"

	"ptah.run/core/annotation"
	"ptah.run/core/schemaext"
	"ptah.run/dialect/clickhouse/chprofile"
)

// ProfileDirective is the Go annotation that declares a settings profile.
const ProfileDirective = "ptah:schema:settingsprofile"

// ProfileAnnotations reads and writes the settings profile directive.
func ProfileAnnotations() annotation.Extension {
	return annotation.Extension{Owner: chprofile.Owner, Kinds: []schemaext.Kind{chprofile.Kind},
		Directives: []annotation.Directive{{Name: ProfileDirective, Description: "Declares a settings profile on ClickHouse.",
			Scopes: []annotation.Scope{annotation.ScopeStruct},
			Attributes: []annotation.Attribute{
				{Name: "name", Description: "Settings profile name.", Value: "string", Required: true},
				{Name: "settings", Description: "Settings with their constraints, as SQL writes them: `max_memory_usage = 10000000000 MAX 20000000000 CONST, readonly = 2`.", Value: "string"},
				{Name: "inherit", Description: "Comma-separated settings profiles to inherit, a later one winning over an earlier one.", Value: "string"},
				{Name: "to", Description: "Users and roles the profile applies to: names, ALL, ALL EXCEPT names, or NONE. Omitted, it applies to nobody.", Value: "string"},
				{Name: "dialects", Description: "Comma-separated target dialects for this declaration.", Value: "list"},
			}}},
		Decode: decodeProfileAnnotation, Coverage: annotation.Unlimited(ProfileCoverage),
		Encoder: profileAnnotations{}, Retainer: profileAnnotations{}, Encodes: []schemaext.Kind{chprofile.Kind}}
}

func decodeProfileAnnotation(declaration annotation.Declaration) ([]annotation.Contribution, error) {
	object, err := profileAnnotation(declaration)
	if err != nil {
		return nil, &annotation.DeclarationError{Declaration: declaration, Err: err}
	}
	return []annotation.Contribution{{Object: &object, Source: declaration, Label: "settings profile " + object.Ref.Name.Source}}, nil
}

func profileAnnotation(declaration annotation.Declaration) (schemaext.Object, error) {
	if declaration.Directive != ProfileDirective {
		return schemaext.Object{}, fmt.Errorf("%w: unexpected settings profile directive %q", schemaext.ErrInvalidValue, declaration.Directive)
	}
	attributes := declaration.Attributes
	targets, err := annotationTargets(attributes, declaration.Targets)
	if err != nil {
		return schemaext.Object{}, err
	}
	var definition chprofile.Definition
	if text := attributes["settings"]; text != "" {
		if definition.Settings, err = parseSettings(text); err != nil {
			return schemaext.Object{}, fmt.Errorf("settings: %w", err)
		}
	}
	if definition.Inherit, err = parseProfileNames(attributes["inherit"]); err != nil {
		return schemaext.Object{}, fmt.Errorf("inherit: %w", err)
	}
	if definition.To, err = parseTargets(attributes["to"]); err != nil {
		return schemaext.Object{}, fmt.Errorf("to: %w", err)
	}
	return declareProfile(attributes["name"], definition, declaration.Struct, targets)
}

// profileAnnotations writes profiles as directives and finds the ones a
// document holds already.
type profileAnnotations struct{}

// EncodeAnnotations writes one directive for each profile.
func (profileAnnotations) EncodeAnnotations(ctx context.Context, request annotation.EncodeRequest) (annotation.EncodeResult, error) {
	if err := requireContext(ctx, "settings profile export"); err != nil {
		return annotation.EncodeResult{}, err
	}
	objects := slices.Clone(request.Objects)
	slices.SortFunc(objects, func(a, b schemaext.Object) int { return schemaext.CompareRefs(a.Ref, b.Ref) })
	var result annotation.EncodeResult
	for _, object := range objects {
		declared, err := declaredProfile(object)
		if err != nil {
			return annotation.EncodeResult{}, err
		}
		encoded := annotation.EncodedDirective{Directive: ProfileDirective, Placement: annotation.AfterViews,
			Attributes: []annotation.EncodedAttribute{{Name: "name", Value: object.Ref.Name.Source}}}
		for _, part := range [][2]string{
			{"settings", chprofile.FormatSettings(chprofile.Definition{Settings: declared.Settings})},
			{"inherit", chprofile.FormatNames(declared.Inherit)},
			{"to", chprofile.FormatTargets(declared.To)},
		} {
			if part[1] != "" {
				encoded.Attributes = append(encoded.Attributes, annotation.EncodedAttribute{Name: part[0], Value: part[1]})
			}
		}
		if statesTargets(object.Targets) {
			encoded.Targets = slices.Clone(object.Targets)
		}
		result.Directives = append(result.Directives, encoded)
	}
	return result, ctx.Err()
}

// RetainAnnotations reports the declarations an export keeps: those whose
// profile the exported schema holds unchanged.
func (profileAnnotations) RetainAnnotations(ctx context.Context, request annotation.RetentionRequest) ([]bool, error) {
	return retained(ctx, request, profileAnnotation)
}

// retained reports, for each declaration, whether the exported schema holds the
// object it declares unchanged.
func retained(ctx context.Context, request annotation.RetentionRequest, read func(annotation.Declaration) (schemaext.Object, error)) ([]bool, error) {
	if err := requireContext(ctx, "annotation retention"); err != nil {
		return nil, err
	}
	kept := make([]bool, len(request.Declarations))
	for i, declaration := range request.Declarations {
		expected, err := read(declaration)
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
