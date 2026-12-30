package schemaext

// Dictionary describes a keyed lookup populated by a source table. Attributes
// and Key are SQL lists. Source, Layout and Lifetime hold the contents of
// the respective clauses without the outer parentheses.
type Dictionary struct {
	Schema     string `json:"schema,omitempty"`
	Name       string `json:"name"`
	Attributes string `json:"attributes"`
	Key        string `json:"key"`
	Source     string `json:"source"`
	Layout     string `json:"layout"`
	Lifetime   string `json:"lifetime"`
}
