// Package projectpolicy holds planning choices without the project loader
// or its network clients.
package projectpolicy

// ConfigBool preserves whether a boolean project config value was set
// explicitly, which is needed for Atlas global/env inheritance.
type ConfigBool struct {
	Value bool
	Set   bool
}

// SchemaModeSetting is one setting of the unlabeled schema.mode block and the
// selector types a false value leaves out.
type SchemaModeSetting struct {
	Name  string
	Types []string
}

// TablesSetting identifies the selector types controlled by schema.mode.tables.
func TablesSetting() SchemaModeSetting {
	return SchemaModeSetting{Name: "tables", Types: []string{"table"}}
}

// ViewsSetting identifies the selector types controlled by schema.mode.views.
func ViewsSetting() SchemaModeSetting {
	return SchemaModeSetting{Name: "views", Types: []string{"view", "materialized_view", "continuous_aggregate"}}
}

// TriggersSetting identifies the selector types controlled by schema.mode.triggers.
func TriggersSetting() SchemaModeSetting {
	return SchemaModeSetting{Name: "triggers", Types: []string{"trigger"}}
}

// FuncsSetting identifies the selector types controlled by schema.mode.funcs.
func FuncsSetting() SchemaModeSetting {
	return SchemaModeSetting{Name: "funcs", Types: []string{"function", "aggregate"}}
}

// TypesSetting identifies the selector types controlled by schema.mode.types.
func TypesSetting() SchemaModeSetting {
	return SchemaModeSetting{Name: "types", Types: []string{"enum", "domain", "composite_type", "range", "type"}}
}

// SchemaObjectTypes returns the selector types that belong to schemas.
func SchemaObjectTypes() []string {
	var types []string
	for _, setting := range []SchemaModeSetting{TablesSetting(), ViewsSetting(), TriggersSetting(), FuncsSetting(), TypesSetting()} {
		types = append(types, setting.Types...)
	}
	return types
}

// MergeTreeDiffConfig holds the execution scope and mutation choices of a
// labeled diff. Empty settings leave DDL local and avoid indexing old parts.
type MergeTreeDiffConfig struct {
	// Cluster is the cluster name or server macro to which DDL is distributed.
	Cluster string
	// MaterializeIndex asks the plan to build new skip indexes on existing parts.
	MaterializeIndex ConfigBool
}
