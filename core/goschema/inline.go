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

type inlineTypeDeclaration struct {
	scope    packageScope
	position token.Position
	conflict token.Position
}

// inlineTypes tracks references until the walk has read all files. The model
// expands an inline embedding by its bare struct name, so a name declared in
// several packages of the same root cannot be expanded safely.
type inlineTypes struct {
	declarations map[string]inlineTypeDeclaration
	references   []inlineTypeReference
	annotations  []sourceAnnotation
}

func (in *inlineTypes) record(name string, scope packageScope, position token.Position) {
	previous, found := in.declarations[name]
	if !found {
		in.declarations[name] = inlineTypeDeclaration{scope: scope, position: position}
	} else if previous.scope != scope && !previous.conflict.IsValid() {
		previous.conflict = position
		in.declarations[name] = previous
	}
}

func (in *inlineTypes) validate() error {
	for _, ref := range in.references {
		declared := in.declarations[ref.name]
		if declared.conflict.IsValid() {
			err := inlineTypeError(ref.position, ref.name)
			err.Message += fmt.Sprintf("; found declarations at %s and %s", declared.position, declared.conflict)
			return err
		}
		if declared.scope != ref.scope {
			return inlineTypeError(ref.position, ref.name)
		}
	}
	return nil
}

func inlineTypeError(position token.Position, name string) *ptaherr.ParseError {
	return &ptaherr.ParseError{
		File: position.Filename, Line: position.Line, Column: position.Column, Directive: "ptah:embedded",
		Err:     ptaherr.ErrInvalidAttributeValue,
		Message: fmt.Sprintf("cannot resolve inline embedded type %q on //ptah:embedded; declare the struct in the same Go package with a name unique in the schema root", name),
	}
}
