package schemaext

import "ptah.run/core/coverage"

// ServerObject is a declared value of an object that belongs to the whole
// database server rather than to one database, such as a ClickHouse settings
// profile. Creating one on a dev server changes it for everything on that
// server, and resetting the dev database does not remove it.
type ServerObject interface {
	Value
	// ServerObjectLabel names the value's form for a reader, such as "settings
	// profile".
	ServerObjectLabel() string
	// ServerObjectKind describes the kind of the value. It reads nothing of the
	// value, so the prototype of a codec answers it.
	ServerObjectKind() ServerObjectKind
}

// ServerObjectKind describes a kind of [ServerObject].
type ServerObjectKind struct {
	// Model is the kind of the values.
	Model Kind
	// NotDescribed is the name a read records for the kind where it could not
	// read it.
	NotDescribed coverage.Kind
	// Statements are the words that name an object of the kind in its DDL, such
	// as "SETTINGS PROFILE", in upper case with single spaces. A kind with
	// several forms has several.
	Statements []string
}

// ServerObjectKinds returns the kinds of r whose declared values are a
// [ServerObject], in the order of their names.
func (r Registry) ServerObjectKinds() []ServerObjectKind {
	var kinds []ServerObjectKind
	for _, key := range r.definitions {
		if described := r.codecs[key].serverObject; described != nil {
			kinds = append(kinds, *described)
		}
	}
	return kinds
}

// serverObjectKind is what the prototype of a codec says of its kind, and nil
// for a kind whose objects belong to one database.
func serverObjectKind(prototype Payload) *ServerObjectKind {
	declared, server := prototype.(ServerObject)
	if !server {
		return nil
	}
	return new(declared.ServerObjectKind())
}

// RoleNamer is a value of an object that names roles, such as the ones a
// ClickHouse row policy or settings profile applies to. A read describes a role
// such an object names, and a read that leaves the object out needs the role for
// nothing.
type RoleNamer interface {
	Value
	// NamedRoles returns the names, in no order. A name can be a user's where the
	// engine takes either.
	NamedRoles() []string
}

// PartlyStated is a declared value that may leave out something a comparison then
// cannot check, such as a ClickHouse named collection, whose statements name an
// environment variable in place of a value.
type PartlyStated interface {
	Value
	// Unstated returns the parts current, the same object of the other side, holds
	// as well and the declaration does not state, in a stable order.
	Unstated(current Value) []UnstatedPart
}

// UnstatedPart is one part of an object no comparison reads.
type UnstatedPart struct {
	// Label names what the part is, such as "named collection value".
	Label string
	// Name is the part's name within the object, such as a key.
	Name string
	// Reason says why it is not compared.
	Reason string
}
