package wireshape_test

import (
	"encoding/json"
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/core/schemaext"
	"ptah.run/internal/wireshape"
)

type part struct {
	Name string `json:"name"`
}

func (*part) Kind() schemaext.Kind     { return "example.org/part" }
func (v *part) Clone() schemaext.Value { return new(*v) }
func (v *part) Equal(other schemaext.Value) bool {
	w, ok := other.(*part)
	return ok && *v == *w
}

func partCodec(representation schemaext.Representation) schemaext.Codec {
	name := []string{"name"}
	return schemaext.ModelCodec[*part]{
		Prototype: &part{}, Representation: representation, Version: 1, Definition: json.RawMessage(`{}`),
		Shape: wireshape.Object(schemaext.ObjectShape{Name: string(representation) + " part", Allowed: name, Required: name}),
	}.Codec()
}

var (
	sides  = []string{"before", "after"}
	change = wireshape.Change(schemaext.ObjectShape{Name: "change", Allowed: []string{"before", "after", "note"}, Nullable: sides},
		[]schemaext.Codec{partCodec(schemaext.Desired), partCodec(schemaext.Observed)})
	operation = wireshape.Operation(schemaext.ObjectShape{Name: "operation", Allowed: []string{"table", "part"}}, "part", partCodec(schemaext.Desired))
)

func TestShapes_HappyPath(t *testing.T) {
	tests := []struct {
		name     string
		shape    func(json.RawMessage) error
		document string
	}{
		{name: "both sides", shape: change, document: `{"before":{"name":"a"},"after":{"name":"b"}}`},
		{name: "a side written as null", shape: change, document: `{"before":null,"after":{"name":"b"}}`},
		{name: "a side left out", shape: change, document: `{"before":{"name":"a"},"note":"x"}`},
		{name: "the part of an operation", shape: operation, document: `{"table":"t","part":{"name":"a"}}`},
		{name: "an operation without its part", shape: operation, document: `{"table":"t"}`},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			qt.New(t).Assert(test.shape(json.RawMessage(test.document)), qt.IsNil)
		})
	}
}

func TestShapes_FailurePath(t *testing.T) {
	tests := []struct {
		name     string
		shape    func(json.RawMessage) error
		document string
		wantErr  string
	}{
		{name: "a key of the change", shape: change, document: `{"then":{}}`, wantErr: `.*unknown change property "then"`},
		{name: "before is held to the observed model", shape: change, document: `{"before":{}}`, wantErr: `.*missing observed part property "name"`},
		{name: "after is held to the desired model", shape: change, document: `{"after":{}}`, wantErr: `.*missing desired part property "name"`},
		{name: "before is judged first", shape: change, document: `{"after":{},"before":{}}`, wantErr: `.*missing observed part property "name"`},
		{name: "the part of an operation", shape: operation, document: `{"part":{"Name":"a"}}`, wantErr: `.*unknown desired part property "Name"`},
		{name: "a null part", shape: operation, document: `{"part":null}`, wantErr: `.*operation property "part" cannot be null`},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)

			err := test.shape(json.RawMessage(test.document))

			c.Assert(err, qt.ErrorIs, schemaext.ErrInvalidValue)
			c.Assert(err, qt.ErrorMatches, test.wantErr)
		})
	}
}
