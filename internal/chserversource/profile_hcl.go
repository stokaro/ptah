package chserversource

import (
	"context"
	"fmt"
	"strings"

	"ptah.run/core/hclext"
	"ptah.run/core/platform"
	"ptah.run/core/schemaext"
	"ptah.run/dialect/clickhouse/chprofile"
	"ptah.run/dialect/clickhouse/chschema"
	"ptah.run/internal/chddl"
)

const (
	profileBlock    = "settings_profile"
	settingBlock    = "setting"
	writabilityName = "writability"
)

// ProfileHCL reads and writes the `settings_profile` block as Atlas documents
// it: `setting` blocks, `inherit`, and one of `to`, `to_all` and
// `to_all_except`.
func ProfileHCL() hclext.Extension {
	return hclext.Extension{Owner: chprofile.Owner, Kinds: []schemaext.Kind{chprofile.Kind},
		Blocks: []hclext.Block{{Site: hclext.TopLevel, Type: profileBlock, Naming: hclext.JoinedName, Dialects: ownTargets(), Unscoped: true,
			Attributes: []hclext.Attribute{
				{Name: "inherit", Kind: hclext.Refs, Refers: profileBlock},
				{Name: "to", Kind: hclext.Refs, Refers: "role"},
				{Name: "to_all", Kind: hclext.Bool},
				{Name: "to_all_except", Kind: hclext.Refs, Refers: "role"},
			},
			Children: []hclext.Child{{Type: settingBlock, Attributes: []hclext.Attribute{
				{Name: "value", Kind: hclext.Text}, {Name: "min", Kind: hclext.Text}, {Name: "max", Kind: hclext.Text}, {Name: writabilityName, Kind: hclext.Text},
			}}}}},
		Decoder: profileBlocks{}, Encoder: profileBlocks{},
		Coverage: func(hclext.CoverageRequest) (schemaext.Coverage, error) { return ProfileCoverage() },
	}
}

// profileBlocks reads and writes the settings profile blocks of one document.
type profileBlocks struct{}

// DecodeHCL declares one profile for each block.
func (profileBlocks) DecodeHCL(ctx context.Context, request hclext.Request) (hclext.Result, error) {
	if err := requireContext(ctx, "settings profile decoding"); err != nil {
		return hclext.Result{}, err
	}
	result := hclext.Result{Declarations: make([]hclext.Declaration, 0, len(request.Claims))}
	for i, claim := range request.Claims {
		definition, err := hclProfile(claim)
		if err != nil {
			return hclext.Result{}, &hclext.ClaimError{Claim: i, Err: err}
		}
		object, err := declareProfile(claim.Name, definition, "", nil)
		if err != nil {
			return hclext.Result{}, &hclext.ClaimError{Claim: i, Err: err}
		}
		result.Declarations = append(result.Declarations, hclext.Declaration{Objects: []schemaext.Object{object}})
	}
	return result, ctx.Err()
}

func hclProfile(claim hclext.Claim) (chprofile.Definition, error) {
	definition := chprofile.Definition{Inherit: referencedNames(claim.Attributes["inherit"])}
	for _, child := range claim.Children {
		setting := chprofile.Setting{Name: child.Name, Writability: writability(child.Attributes[writabilityName].Text)}
		for name, part := range map[string]*string{"value": &setting.Value, "min": &setting.Min, "max": &setting.Max} {
			if value, written := child.Attributes[name]; written {
				*part = chddl.Value(value.Text)
			}
		}
		definition.Settings = append(definition.Settings, setting)
	}
	named, except := referencedNames(claim.Attributes["to"]), referencedNames(claim.Attributes["to_all_except"])
	all := claim.Attributes["to_all"].Bool
	stated := 0
	for _, states := range []bool{len(named) > 0, all, len(except) > 0} {
		if states {
			stated++
		}
	}
	if stated > 1 {
		return definition, fmt.Errorf("%w: settings_profile %q takes one of to, to_all and to_all_except", schemaext.ErrInvalidValue, claim.Name)
	}
	definition.To = chschema.RoleSelection{All: all || len(except) > 0, Names: named, Except: except}
	return definition, nil
}

func referencedNames(value hclext.Value) []string {
	var names []string
	for _, reference := range value.References {
		names = append(names, reference.Name)
	}
	return names
}

// writability reads the word a format states it with. READONLY is the server's
// other word for CONST.
func writability(text string) chprofile.Writability {
	word := strings.ToUpper(strings.TrimSpace(text))
	if word == "READONLY" {
		return chprofile.Const
	}
	return chprofile.Writability(word)
}

// EncodeHCL writes one block for each profile.
func (profileBlocks) EncodeHCL(ctx context.Context, request hclext.EncodeRequest) (hclext.EncodeResult, error) {
	if err := requireContext(ctx, "settings profile export"); err != nil {
		return hclext.EncodeResult{}, err
	}
	var result hclext.EncodeResult
	for _, object := range request.Objects {
		declared, err := declaredProfile(object)
		if err != nil {
			return hclext.EncodeResult{}, err
		}
		block := hclext.EncodedBlock{Type: profileBlock, Placement: hclext.AfterTables, SchemaRole: hclext.SchemaAddress, Name: object.Ref.Name.Source, Object: object.Ref,
			Targets: []string{platform.ClickHouse},
			Path:    "settings_profiles." + object.Ref.Name.Source}
		add := func(name string, value hclext.Value, written bool) {
			if written {
				block.Attributes = append(block.Attributes, hclext.EncodedAttribute{Name: name, Value: value})
			}
		}
		add("inherit", hclext.Value{Kind: hclext.TextList, Texts: declared.Inherit}, len(declared.Inherit) > 0)
		add("to", roleReferences(declared.To.Names), len(declared.To.Names) > 0)
		add("to_all", hclext.Value{Kind: hclext.Bool, Bool: true}, declared.To.All && len(declared.To.Except) == 0)
		add("to_all_except", roleReferences(declared.To.Except), len(declared.To.Except) > 0)
		for _, setting := range declared.Settings {
			child := hclext.EncodedChild{Type: settingBlock, Name: setting.Name}
			for _, part := range [][2]string{{"value", setting.Value}, {"min", setting.Min}, {"max", setting.Max}} {
				if part[1] != "" {
					child.Attributes = append(child.Attributes, hclext.EncodedAttribute{Name: part[0], Value: hclLiteral(part[1])})
				}
			}
			if setting.Writability != "" {
				child.Attributes = append(child.Attributes, hclext.EncodedAttribute{Name: writabilityName,
					Value: hclext.Value{Kind: hclext.String, Text: string(setting.Writability)}})
			}
			block.Children = append(block.Children, child)
		}
		result.Blocks = append(result.Blocks, block)
	}
	return result, ctx.Err()
}

func roleReferences(names []string) hclext.Value {
	value := hclext.Value{Kind: hclext.Refs}
	for _, name := range names {
		value.References = append(value.References, hclext.Reference{Kind: "role", Name: name})
	}
	return value
}

// hclLiteral is a SQL literal as an HCL value: a whole or decimal number and a
// flag bare, and any other text as a string, which reads back as the same
// literal.
func hclLiteral(sql string) hclext.Value {
	switch {
	case sql == "true", sql == "false":
		return hclext.Value{Kind: hclext.Bool, Bool: sql == "true"}
	case sql != "" && strings.Trim(sql, "0123456789") == "" && chddl.Value(sql) == sql:
		return hclext.Value{Kind: hclext.Number, Text: sql}
	default:
		return hclext.Value{Kind: hclext.String, Text: plain(sql)}
	}
}
