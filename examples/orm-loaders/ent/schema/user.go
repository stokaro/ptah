// Package schema defines the Ent model the loader reads.
package schema

import (
	"entgo.io/ent"
	"entgo.io/ent/schema/field"
)

// User identifies an account by its unique email address.
type User struct{ ent.Schema }

// Fields declares the columns Ent adds alongside the user ID.
func (User) Fields() []ent.Field {
	return []ent.Field{field.String("email").Unique()}
}
