// Package pgsettings owns PostgreSQL storage, access method and replica
// identity settings. Each has its own coverage, so omission never changes
// another setting or resets one the author did not specify.
package pgsettings

import (
	"encoding/json"
	"fmt"
	"regexp"
	"slices"
	"strconv"
	"strings"

	"ptah.run/core/ast"
	"ptah.run/core/schemaext"
	"ptah.run/dialect/postgres/pgtable"
)

const (
	Owner   = pgtable.Owner
	Storage = "storage_params"
	Replica = "replica_identity"
	Access  = "access_method"
)

func Classes() []string { return []string{Storage, Replica, Access} }

// Setting is either an access method, a replica identity or a complete set
// of storage parameters. Index holds the name for REPLICA IDENTITY USING INDEX.
type Setting struct {
	Class      string   `json:"class"`
	Value      string   `json:"value,omitempty"`
	Index      string   `json:"index,omitempty"`
	Parameters []string `json:"parameters,omitempty"`
	ReadOnly   bool     `json:"read_only,omitempty"`
}

func Kind(class string) schemaext.Kind {
	return schemaext.Kind(Owner + "/" + strings.ReplaceAll(class, "_", "-"))
}
func (s *Setting) Kind() schemaext.Kind { return Kind(s.Class) }
func (s *Setting) Copy() *Setting {
	if s == nil {
		return nil
	}
	c := *s
	c.Parameters = slices.Clone(s.Parameters)
	return &c
}
func (s *Setting) Clone() schemaext.Value { return s.Copy() }
func (s *Setting) Equal(value schemaext.Value) bool {
	o, ok := value.(*Setting)
	return ok && s != nil && o != nil && s.Class == o.Class && s.Value == o.Value && s.Index == o.Index && slices.Equal(s.Parameters, o.Parameters)
}

var parameterName = regexp.MustCompile(`^[a-z][a-z0-9_]*$`)
var parameterValue = regexp.MustCompile(`^(?:[+-]?[0-9]+(?:\.[0-9]+)?|[a-z][a-z0-9_]*)$`)

func (s *Setting) Validate() error {
	if s == nil {
		return fmt.Errorf("%w: missing PostgreSQL table setting", schemaext.ErrInvalidValue)
	}
	if s.Class != Storage && len(s.Parameters) != 0 || s.Class != Replica && s.Index != "" || s.Class != Access && s.ReadOnly {
		return fmt.Errorf("%w: incompatible PostgreSQL table settings", schemaext.ErrInvalidValue)
	}
	switch s.Class {
	case Storage:
		return s.validateStorage()
	case Access:
		if strings.TrimSpace(s.Value) == "" {
			return fmt.Errorf("table access method must be nonempty")
		}
		if err := schemaext.ValidText("table access method", s.Value); err != nil {
			return err
		}
	case Replica:
		if !slices.Contains([]string{"DEFAULT", "FULL", "NOTHING", "USING INDEX"}, s.Value) {
			return fmt.Errorf("invalid PostgreSQL replica identity %q", s.Value)
		}
		if (s.Value == "USING INDEX") != (s.Index != "") {
			return fmt.Errorf("replica identity USING INDEX requires exactly one index")
		}
		if s.Index != "" {
			return schemaext.ValidText("replica identity index", s.Index)
		}
	default:
		return fmt.Errorf("unknown PostgreSQL table setting %q", s.Class)
	}
	return nil
}

// Change keeps the full prior value for a reversible migration.
func (s *Setting) validateStorage() error {
	if s.Value != "" {
		return fmt.Errorf("storage_params requires named parameters")
	}
	seen := make(map[string]bool)
	for _, option := range s.Parameters {
		name, value, ok := strings.Cut(option, "=")
		if !ok || seen[name] || !parameterName.MatchString(name) || !parameterValue.MatchString(value) {
			return fmt.Errorf("invalid or duplicate PostgreSQL storage parameter %q", option)
		}
		if name == "fillfactor" {
			n, err := strconv.Atoi(value)
			if err != nil || n < 10 || n > 100 {
				return fmt.Errorf("fillfactor must be an integer between 10 and 100")
			}
		}
		seen[name] = true
	}
	return nil
}

type Change struct {
	Before Setting `json:"before"`
	After  Setting `json:"after"`
}

func (c *Change) Kind() schemaext.Kind { return c.After.Kind() + "-change" }
func (c *Change) Copy() *Change {
	if c == nil {
		return nil
	}
	return &Change{Before: *c.Before.Copy(), After: *c.After.Copy()}
}
func (c *Change) CloneChange() schemaext.ChangeValue { return c.Copy() }
func (c *Change) Effect() schemaext.Effect {
	return schemaext.Effect{Impact: schemaext.Behavioral, Reason: "changes PostgreSQL table " + c.After.Class}
}
func (c *Change) Validate() error {
	if c == nil || c.Before.Class != c.After.Class {
		return fmt.Errorf("PostgreSQL table setting change has inconsistent operands")
	}
	if err := c.Before.Validate(); err != nil {
		return err
	}
	if c.Before.ReadOnly {
		return fmt.Errorf("SET ACCESS METHOD requires PostgreSQL 15 or later")
	}
	return c.After.Validate()
}

type Operation struct{ Change }

func (o *Operation) Kind() schemaext.Kind { return o.After.Kind() + "-alter" }
func (o *Operation) Copy() *Operation {
	if o == nil {
		return nil
	}
	return &Operation{*o.Change.Copy()}
}
func (o *Operation) CloneExtension() ast.ExtensionPayload { return o.Copy() }

func settingShape(data json.RawMessage) error {
	_, err := schemaext.DecodeObject(data, schemaext.ObjectShape{Name: "table setting", Allowed: []string{"class", "value", "index", "parameters", "read_only"}, Required: []string{"class"}})
	return err
}
func changeShape(data json.RawMessage) error {
	fields, err := schemaext.DecodeObject(data, schemaext.ObjectShape{Name: "table setting change", Allowed: []string{"before", "after"}, Required: []string{"before", "after"}})
	if err != nil {
		return err
	}
	for _, f := range fields {
		if err := settingShape(f); err != nil {
			return err
		}
	}
	return nil
}

func Codecs() []schemaext.Codec {
	var codecs []schemaext.Codec
	for _, class := range Classes() {
		s := Setting{Class: class}
		def := `{"type":"object","required":["class"],"additionalProperties":false,"properties":{"class":{"enum":["` + class + `"]},"value":{"type":"string"},"index":{"type":"string"},
"parameters":{"type":"array","items":{"type":"string"}},"read_only":{"type":"boolean"}}}`
		for _, rep := range []schemaext.Representation{schemaext.Desired, schemaext.Observed} {
			codecs = append(codecs, schemaext.ModelCodec[*Setting]{Prototype: &s, Representation: rep, Version: 1, Definition: json.RawMessage(def), Shape: settingShape, Validate: func(v *Setting) error {
				if v == nil || v.Class != class {
					return fmt.Errorf("expected %s", class)
				}
				return v.Validate()
			}, Clone: (*Setting).Copy}.Codec())
		}
		c := Change{Before: s, After: s}
		shape := json.RawMessage(`{"type":"object","required":["before","after"],"additionalProperties":false,"properties":{"before":` + def + `,"after":` + def + `}}`)
		validate := func(change *Change) error {
			if change == nil || change.After.Class != class {
				return fmt.Errorf("expected a %s change", class)
			}
			return change.Validate()
		}
		codecs = append(codecs,
			schemaext.ModelCodec[*Change]{Prototype: &c, Representation: schemaext.Change, Version: 1, Definition: shape,
				Shape: changeShape, Validate: validate, Clone: (*Change).Copy}.Codec(),
			schemaext.ModelCodec[*Operation]{Prototype: &Operation{c}, Representation: schemaext.Operation, Version: 1, Definition: shape,
				Shape: changeShape, Validate: func(op *Operation) error { return validate(&op.Change) }, Clone: (*Operation).Copy}.Codec())
	}
	return codecs
}

var owned = schemaext.OwnedCoverageSource(Owner, Codecs)

func Coverage(rep schemaext.Representation) (schemaext.Coverage, error) {
	var result schemaext.Coverage
	for _, class := range Classes() {
		c, err := owned(Kind(class), rep, schemaext.Knowledge{State: schemaext.Complete}, nil)
		if err != nil {
			return result, err
		}
		result, err = result.Combine(c)
		if err != nil {
			return result, err
		}
	}
	return result, nil
}
