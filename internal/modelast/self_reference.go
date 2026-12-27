package modelast

import (
	"ptah.run/core/ast"
	"ptah.run/core/schemamodel"
)

// WithSelfReferenceClauses gives ref what the declaration of a key a table
// has on itself states beyond the reference: its actions, its MATCH type, its
// deferral and its enforcement.
func WithSelfReferenceClauses(ref *ast.ForeignKeyRef, declared schemamodel.SelfReferencingFK) {
	ref.OnDelete, ref.OnUpdate = declared.OnDelete, declared.OnUpdate
	ref.Match = declared.Match
	ref.Deferrable, ref.Initially = declared.Deferrable, declared.Initially
	ref.NotEnforced = declared.NotEnforced
}
