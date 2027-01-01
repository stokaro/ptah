package modelast

import (
	"ptah.run/core/ast"
	"ptah.run/core/schemamodel"
)

// WithFieldReferenceClauses gives ref what a field's foreign key states beyond
// the reference: its actions, its MATCH type, its deferral and its enforcement.
// A reference built with fewer adds a key that checks what the declaration says
// it does not (stokaro/ptah#3853).
func WithFieldReferenceClauses(ref *ast.ForeignKeyRef, field schemamodel.Field) {
	ref.OnDelete, ref.OnUpdate = field.OnDelete, field.OnUpdate
	ref.Match = field.ForeignKeyMatch
	ref.Deferrable, ref.Initially = field.Deferrable, field.Initially
	ref.NotEnforced = field.ForeignKeyNotEnforced
}

// WithSelfReferenceClauses gives ref what the declaration of a key a table
// has on itself states beyond the reference, as [WithFieldReferenceClauses]
// does for a field.
func WithSelfReferenceClauses(ref *ast.ForeignKeyRef, declared schemamodel.SelfReferencingFK) {
	ref.OnDelete, ref.OnUpdate = declared.OnDelete, declared.OnUpdate
	ref.Match = declared.Match
	ref.Deferrable, ref.Initially = declared.Deferrable, declared.Initially
	ref.NotEnforced = declared.NotEnforced
}
