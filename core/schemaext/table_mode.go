package schemaext

// TableMode holds options that change how a SQL Server table stores rows.
type TableMode struct {
	MemoryOptimized bool          `json:"memory_optimized,omitempty"`
	Graph           string        `json:"graph,omitempty"`
	Period          *SystemPeriod `json:"period,omitempty"`
}

// SystemPeriod pairs generated row boundaries. When Versioned is true,
// history belongs to this table even when its schema differs.
type SystemPeriod struct {
	Start         string `json:"start"`
	End           string `json:"end"`
	HiddenStart   bool   `json:"hidden_start,omitempty"`
	HiddenEnd     bool   `json:"hidden_end,omitempty"`
	Versioned     bool   `json:"versioned,omitempty"`
	HistorySchema string `json:"history_schema,omitempty"`
	HistoryTable  string `json:"history_table,omitempty"`
	Retention     int    `json:"retention,omitempty"`
	Unit          string `json:"unit,omitempty"`
}

// FullTextCatalog describes a database-level full-text index container.
type FullTextCatalog struct {
	Name    string `json:"name"`
	Default bool   `json:"default,omitempty"`
}

// FullTextIndex holds the table, full-text columns and unique key a
// SQL Server full-text index needs. A table can have at most one.
type FullTextIndex struct {
	Schema  string   `json:"schema,omitempty"`
	Table   string   `json:"table"`
	Columns []string `json:"columns"`
	Key     string   `json:"key"`
	Primary bool     `json:"primary,omitempty"`
	Catalog string   `json:"catalog,omitempty"`
}
