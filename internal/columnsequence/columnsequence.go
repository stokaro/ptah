// Package columnsequence answers which sequence is part of a PostgreSQL
// column: the one a serial or an identity column creates.
//
// Such a sequence is never described as a sequence of its own, because
// writing the column back creates it. Something that names it -- a grant, or
// a selector -- therefore reaches it through the column. On a database the
// catalog says which column owns it, and [catalog.Column.OwnedSequence]
// carries that answer. A desired schema has no catalog, and a column that is
// not created yet has no sequence, so this package answers there with the name
// PostgreSQL gives the sequence when it creates the column.
package columnsequence

import (
	"ptah.run/core/schemamodel"
	"ptah.run/internal/pgname"
)

// Declared answers the name of the sequence field creates as a column of
// table, and whether it creates one, as [pgname.ColumnSequence] answers it
// for the field's name, type and identity clause. A sequence a column draws
// from through an ordinary nextval default is declared on its own and is not
// this column's.
//
// An explicit SEQUENCE NAME takes precedence. Only the server knows which
// suffix it adds if the generated name conflicts with another relation.
func Declared(table string, field schemamodel.Field) (string, bool) {
	return pgname.ColumnSequence(table, field.Name, field.Type, field.IdentityGeneration, field.IdentityOptions)
}
