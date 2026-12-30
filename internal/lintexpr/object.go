package lintexpr

import (
	"fmt"

	"github.com/zclconf/go-cty/cty"
)

// Object is the object visible to one invocation of a schema rule.
type Object struct {
	Kind, Name, Table, Schema             string
	Added, Changed                        bool
	Columns, PrimaryKey                   []string
	DataType, ReferencedTable             string
	Nullable, Unique, RLSEnabled, Indexed bool
}

func objectRoot(name string) bool {
	switch name {
	case "table", "column", "index", "foreign_key":
		return true
	}
	return false
}

// ObjectKind is empty for statement rules.
func (e *Expression) ObjectKind() string { return e.objectKind }

// EvaluateObject binds only the object that the rule addresses.
func (e *Expression) EvaluateObject(code string, scope Scope, obj Object) (bool, error) {
	if obj.Kind != e.objectKind {
		return false, fmt.Errorf("lint rule %s expects a %s", code, e.objectKind)
	}
	ctx := evalContext(scope)
	ctx.Variables[obj.Kind] = obj.value()
	return e.checkValue(code, ctx)
}

func stringsValue(names []string) cty.Value {
	if len(names) == 0 {
		return cty.ListValEmpty(cty.String)
	}
	values := make([]cty.Value, len(names))
	for i, name := range names {
		values[i] = cty.StringVal(name)
	}
	return cty.ListVal(values)
}

func (o Object) value() cty.Value {
	attrs := map[string]cty.Value{
		"name": cty.StringVal(o.Name), "schema": cty.StringVal(o.Schema),
		"added": cty.BoolVal(o.Added), "changed": cty.BoolVal(o.Changed),
	}
	if o.Kind != "table" {
		attrs["table"] = cty.StringVal(o.Table)
	}
	if o.Kind != "column" {
		attrs["columns"] = stringsValue(o.Columns)
	}
	switch o.Kind {
	case "table":
		attrs["primary_key"] = cty.NullVal(cty.List(cty.String))
		if len(o.PrimaryKey) > 0 {
			attrs["primary_key"] = stringsValue(o.PrimaryKey)
		}
		attrs["rls_enabled"] = cty.BoolVal(o.RLSEnabled)
	case "column":
		attrs["nullable"] = cty.BoolVal(o.Nullable)
		attrs["type"] = cty.StringVal(o.DataType)
	case "index":
		attrs["unique"] = cty.BoolVal(o.Unique)
	case "foreign_key":
		attrs["indexed"] = cty.BoolVal(o.Indexed)
		attrs["referenced_table"] = cty.StringVal(o.ReferencedTable)
	}
	return cty.ObjectVal(attrs)
}
