package catalogfield

import (
	"strings"

	"ptah.run/catalog"
	"ptah.run/core/schemaext"
	"ptah.run/internal/tableref"
)

// UserType is the user-defined type of a column a read gives by its bare name:
// a domain, an enum, another type of a schema, or an array of one.
type UserType struct {
	Schema string
	Name   string
	// brackets is what an array type has behind its element type.
	brackets string
}

// BareUserType returns the user-defined type of column, and false where a bare
// name is not what the read reports: for a built-in type, for a type the server
// spelled with its schema or a modifier, and for a read that reports no schema
// of a column's type.
//
// The name alone does not say which type it is where two schemas hold one of
// that name. The server leaves the schema out of the type of a column for an
// enum, and for a domain or an array where the session's search path finds it.
func BareUserType(column catalog.Column) (UserType, bool) {
	if column.UDTSchema == "" {
		return UserType{}, false
	}
	userType := UserType{Schema: column.UDTSchema, Name: column.UDTName}
	switch {
	case column.DomainName != "":
		userType.Schema, userType.Name = column.DomainSchema, column.DomainName
	case strings.EqualFold(column.DataType, "ARRAY"):
		userType.Name, userType.brackets = strings.TrimPrefix(column.UDTName, "_"), "[]"
	case !strings.EqualFold(column.DataType, "USER-DEFINED"):
		return UserType{}, false
	}
	if userType.Name == "" || userType.Schema == "" || userType.Schema == "pg_catalog" {
		return UserType{}, false
	}
	if column.FormattedType == "" {
		return userType, true
	}
	spelled, ok := tableref.Parse(strings.TrimSuffix(column.FormattedType, userType.brackets))
	return userType, ok && !spelled.Qualified && spelled.Name == userType.Name
}

// Qualified is the type with its schema, as a statement writes it.
func (t UserType) Qualified() string {
	return tableref.CanonicalExact(t.Schema, t.Name) + t.brackets
}

// TypeSchemas returns the schemas in which database holds a user-defined type,
// by the name of the type. A type of the connection's own schema has an empty
// one, as the read records it.
func TypeSchemas(database *catalog.Database) map[string][]string {
	schemas := make(map[string][]string)
	for _, enum := range database.Enums {
		schemas[enum.Name] = append(schemas[enum.Name], enum.Schema)
	}
	for _, defined := range schemaext.DefinedTypes(database.FeatureObjects) {
		name := defined.ID.Name.Source
		schemas[name] = append(schemas[name], defined.ID.Schema.Authored())
	}
	return schemas
}
