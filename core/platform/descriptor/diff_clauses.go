package descriptor

// DiffClauses lists statement clauses the target grammar and renderer can
// preserve in a migration. Engines that need a server release check also set
// VersionedGuards. An omitted clause is unavailable.
type DiffClauses struct {
	AddTableIfNotExists    bool `json:"add_table_if_not_exists,omitempty"`
	AddColumnIfNotExists   bool `json:"add_column_if_not_exists,omitempty"`
	AddIndexIfNotExists    bool `json:"add_index_if_not_exists,omitempty"`
	DropTableIfExists      bool `json:"drop_table_if_exists,omitempty"`
	DropTableCascade       bool `json:"drop_table_cascade,omitempty"`
	MaterializedWithNoData bool `json:"materialized_with_no_data,omitempty"`
	VersionedGuards        bool `json:"versioned_guards,omitempty"`
}
