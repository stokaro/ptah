package pgtypename

// Reference is the spelling two references to one PostgreSQL object share,
// such as an operator class or a collation: its parts as the server reads
// them, without the pg_catalog schema the server searches first. Text that is
// no such reference is returned as written.
func Reference(spelling string) string {
	ref, ok := Parse(spelling)
	if !ok || ref.Modifier != "" || ref.Array {
		return spelling
	}
	if ref.Schema == "pg_catalog" {
		ref.Schema = ""
	}
	return ref.String()
}
