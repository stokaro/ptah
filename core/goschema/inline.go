package goschema

import (
	"fmt"
	"go/token"

	"ptah.run/core/ptaherr"
)

type packageScope struct {
	directory string
	name      string
}

type inlineTypeReference struct {
	name     string
	position token.Position
	scope    packageScope
}

// inlineTypes tracks references until the walk has read all files. The model
// expands an inline embedding by its bare struct name, so a name declared in
// several packages of the same root cannot be expanded safely.
type inlineTypes struct {
	declarations map[string]packageScope
	references   []inlineTypeReference
}

func (in *inlineTypes) record(name string, scope packageScope) {
	if previous, found := in.declarations[name]; found && previous != scope {
		scope = packageScope{}
	}
	in.declarations[name] = scope
}

func (in *inlineTypes) validate() error {
	for _, ref := range in.references {
		if in.declarations[ref.name] != ref.scope {
			return inlineTypeError(ref.position, ref.name)
		}
	}
	return nil
}

func inlineTypeError(position token.Position, name string) error {
	return &ptaherr.ParseError{
		File: position.Filename, Line: position.Line, Column: position.Column, Directive: "ptah:embedded",
		Err:     ptaherr.ErrInvalidAttributeValue,
		Message: fmt.Sprintf("cannot resolve inline embedded type %q on //ptah:embedded; declare the struct in the same Go package with a name unique in the schema root", name),
	}
}
