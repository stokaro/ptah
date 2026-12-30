package schemaext

// TableProjection is a named query the server stores with a table. Definition
// includes the outer parentheses as printed by SHOW CREATE TABLE.
type TableProjection struct {
	Name       string `json:"name"`
	Definition string `json:"definition"`
}
