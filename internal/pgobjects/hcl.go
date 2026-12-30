package pgobjects

import (
	"context"
	"fmt"
	"slices"
	"strconv"
	"strings"

	"ptah.run/core/hclext"
	"ptah.run/core/platform"
	"ptah.run/core/schemaext"
	"ptah.run/internal/sqlident"
)

func HCL() hclext.Extension {
	text := func(key string) hclext.Attribute { return hclext.Attribute{Name: key, Kind: hclext.Text} }
	ref := func(key, kind string) hclext.Attribute {
		return hclext.Attribute{Name: key, Kind: hclext.Ref, Refers: kind}
	}
	options := hclext.Attribute{Name: "options", Kind: hclext.TextList}
	blocks := []hclext.Block{
		{Type: Trigger, Naming: hclext.JoinedName, Attributes: []hclext.Attribute{text("on"), {Name: "tags", Kind: hclext.TextList}, ref("execute", "function"), text("mode")}},
		{Type: Server, Naming: hclext.JoinedName, Attributes: []hclext.Attribute{ref("fdw", "extension"), options}},
		{Type: Mapping, Naming: hclext.JoinedName, Attributes: []hclext.Attribute{ref("server", Server), text("user"), options}},
		{Type: Foreign, Naming: hclext.SchemaAndQualifiedName, Attributes: []hclext.Attribute{ref("server", Server), options},
			Children: []hclext.Child{{Type: "column", Attributes: []hclext.Attribute{{Name: "type", Kind: hclext.TypeName}, {Name: "null", Kind: hclext.Bool}}}}},
		{Type: Collation, Naming: hclext.SchemaAndQualifiedName, Attributes: []hclext.Attribute{text("provider"), text("locale"), text("lc_collate"), text("lc_ctype"),
			text("rules"), text("version"), {Name: "deterministic", Kind: hclext.Bool}}},
		{Type: Cast, Naming: hclext.JoinedName, Attributes: []hclext.Attribute{text("source"), text("target"), text("method"), text("context"), {Name: "function", Kind: hclext.Ref, Refers: "function", Optional: true}}},
	}
	for i := range blocks {
		blocks[i].Site = hclext.TopLevel
		blocks[i].Dialects = []string{platform.Postgres}
		blocks[i].Unscoped = true
	}
	return hclext.Extension{Owner: Owner, Kinds: []schemaext.Kind{Kind}, Blocks: blocks, Decoder: Service{}, Encoder: Service{},
		Coverage: func(hclext.CoverageRequest) (schemaext.Coverage, error) { return Coverage(schemaext.Desired) }}
}

func (Service) DecodeHCL(ctx context.Context, r hclext.Request) (hclext.Result, error) {
	var result hclext.Result
	for i, c := range r.Claims {
		d := decodeClaim(c)
		object, err := d.Object()
		if err != nil {
			return result, &hclext.ClaimError{Claim: i, Err: err}
		}
		result.Declarations = append(result.Declarations, hclext.Declaration{Objects: []schemaext.Object{object}})
	}
	return result, ctx.Err()
}

func (Service) EncodeHCL(ctx context.Context, r hclext.EncodeRequest) (hclext.EncodeResult, error) {
	var result hclext.EncodeResult
	for _, o := range r.Objects {
		d, ok := o.Value.(*Definition)
		if !ok {
			return result, fmt.Errorf("unknown database object %T", o.Value)
		}
		b := d.encodeBlock(o)
		result.Blocks = append(result.Blocks, b)
	}
	return result, ctx.Err()
}

func decodeClaim(c hclext.Claim) *Definition {
	d := &Definition{Class: c.Block, Name: c.Name, Schema: c.Schema, Options: slices.Clone(c.Attributes["options"].Texts)}
	attrs := c.Attributes
	if ref := attrs["server"].Reference; ref != nil {
		d.Server = ref.Name
	}
	switch d.Class {
	case Trigger:
		d.Event = attrs["on"].Text
		d.Tags = slices.Clone(attrs["tags"].Texts)
		for i, tag := range d.Tags {
			d.Tags[i] = strings.ToUpper(tag)
		}
		if f := attrs["execute"].Reference; f != nil {
			d.Function = qualified(f.Schema, f.Name)
		}
		d.Mode = strings.ToUpper(attrs["mode"].Text)
	case Server:
		if fdw := attrs["fdw"].Reference; fdw != nil {
			d.Wrapper = fdw.Name
		}
	case Mapping:
		if user := attrs["user"].Text; user != "" {
			d.Name = strings.TrimPrefix(strings.TrimPrefix(user, "role."), "user.")
		}
		if strings.EqualFold(d.Name, "public") {
			d.Name = "PUBLIC"
		}
	case Foreign:
		for _, child := range c.Children {
			nullable, set := child.Attributes["null"]
			d.Columns = append(d.Columns, Column{Name: child.Name, Type: child.Attributes["type"].Text, Required: set && !nullable.Bool})
		}
	case Collation:
		for k, v := range attrs {
			value := v.Text
			if k == "provider" {
				value = strings.ToLower(value)
			}
			if k == "deterministic" {
				value = strconv.FormatBool(v.Bool)
			}
			d.Options = append(d.Options, k+"="+value)
		}
	case Cast:
		if source := attrs["source"].Text; source != "" {
			d.Name = source
		}
		d.Target = attrs["target"].Text
		d.Method = strings.ToUpper(attrs["method"].Text)
		if f := attrs["function"].Reference; f != nil {
			d.Method = "FUNCTION"
			d.Function = qualified(f.Schema, f.Name)
		}
		d.Mode = strings.ToUpper(attrs["context"].Text)
	}

	return d
}

func (d *Definition) encodeBlock(o schemaext.Object) hclext.EncodedBlock {
	b := hclext.EncodedBlock{Type: d.Class, Name: d.Name, Schema: d.Schema, Placement: hclext.AfterTables, Path: o.Ref.Name.Source, Object: o.Ref, SchemaRole: hclext.SchemaAddress}
	add := func(key string, value hclext.Value) {
		b.Attributes = append(b.Attributes, hclext.EncodedAttribute{Name: key, Value: value})
	}
	text := func(key, value string) {
		if value != "" {
			add(key, hclext.Value{Kind: hclext.String, Text: value})
		}
	}
	ref := func(key, kind, value string) {
		parts := sqlident.SplitQualified(value)
		var schema string
		if len(parts) > 1 {
			schema = sqlident.UnquoteDoubleQuoted(parts[0])
		}
		add(key, hclext.Value{Kind: hclext.Ref, Reference: &hclext.Reference{Kind: kind, Schema: schema, Name: sqlident.UnquoteDoubleQuoted(parts[len(parts)-1])}})
	}
	if len(d.Options) != 0 && d.Class != Collation {
		add("options", hclext.Value{Kind: hclext.TextList, Texts: slices.Clone(d.Options)})
	}
	if d.Server != "" {
		ref("server", Server, d.Server)
	}
	switch d.Class {
	case Trigger:
		b.Placement = hclext.AfterTriggers
		text("on", d.Event)
		text("mode", d.Mode)
		ref("execute", "function", d.Function)
		if len(d.Tags) != 0 {
			add("tags", hclext.Value{Kind: hclext.TextList, Texts: slices.Clone(d.Tags)})
		}
	case Server:
		ref("fdw", "extension", d.Wrapper)
	case Mapping:
		b.Name = d.Server + "_" + d.Name
		text("user", d.Name)
	case Collation:
		b.Placement = hclext.BeforeTypes
		b.SchemaRole = hclext.SchemaNamespace
		for _, option := range d.Options {
			k, v, _ := strings.Cut(option, "=")
			if k == "deterministic" {
				add(k, hclext.Value{Kind: hclext.Bool, Bool: v == "true"})
			} else {
				text(k, v)
			}
		}
	case Foreign:
		b.SchemaRole = hclext.SchemaNamespace
		for _, col := range d.Columns {
			b.Children = append(b.Children, hclext.EncodedChild{Type: "column", Name: col.Name,
				Attributes: []hclext.EncodedAttribute{{Name: "type", Value: hclext.Value{Kind: hclext.SQL, Text: col.Type}},
					{Name: "null", Value: hclext.Value{Kind: hclext.Bool, Bool: !col.Required}}}})
		}
	case Cast:
		b.Name = d.Name + "_as_" + d.Target
		text("source", d.Name)
		text("target", d.Target)
		text("method", d.Method)
		text("context", d.Mode)
		if d.Function != "" {
			ref("function", "function", d.Function)
		}
	}

	return b
}
