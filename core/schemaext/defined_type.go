package schemaext

// SQLServerType declares an alias of a scalar type or a table type. A table
// type has at least one column and no scalar base.
type SQLServerType struct {
	Schema          string       `json:"schema,omitempty"`
	Name            string       `json:"name"`
	Base            string       `json:"base,omitempty"`
	Nullable        bool         `json:"nullable,omitempty"`
	Columns         []TypeColumn `json:"columns,omitempty"`
	PrimaryKey      []string     `json:"primary_key,omitempty"`
	MemoryOptimized bool         `json:"memory_optimized,omitempty"`
}

// TypeColumn describes a field of a table type in declaration order.
type TypeColumn struct {
	Name     string `json:"name"`
	Type     string `json:"type"`
	Nullable bool   `json:"nullable,omitempty"`
}
