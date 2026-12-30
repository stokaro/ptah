package projectconfig

import "ptah.run/core/planext"

// GuardDiff holds the operator's statement guard and cascade selections.
// Explicit false overrides a broader request.
type GuardDiff struct {
	AddTableIfNotExists  ConfigBool
	AddColumnIfNotExists ConfigBool
	AddIndexIfNotExists  ConfigBool
	DropTableIfExists    ConfigBool
	DropTableCascade     ConfigBool
}

func (g GuardDiff) mergedWith(v GuardDiff) GuardDiff {
	return GuardDiff{
		AddTableIfNotExists:  mergeBool(g.AddTableIfNotExists, v.AddTableIfNotExists),
		AddColumnIfNotExists: mergeBool(g.AddColumnIfNotExists, v.AddColumnIfNotExists),
		AddIndexIfNotExists:  mergeBool(g.AddIndexIfNotExists, v.AddIndexIfNotExists),
		DropTableIfExists:    mergeBool(g.DropTableIfExists, v.DropTableIfExists),
		DropTableCascade:     mergeBool(g.DropTableCascade, v.DropTableCascade),
	}
}

// StatementClauses returns the statement requests after resolving project overrides.
func (c DiffConfig) StatementClauses() planext.StatementClauses {
	return planext.StatementClauses{
		AddTableIfNotExists:    c.Guards.AddTableIfNotExists.Value,
		AddColumnIfNotExists:   c.Guards.AddColumnIfNotExists.Value,
		AddIndexIfNotExists:    c.Guards.AddIndexIfNotExists.Value,
		DropTableIfExists:      c.Guards.DropTableIfExists.Value,
		DropTableCascade:       c.Guards.DropTableCascade.Value,
		MaterializedWithNoData: c.Postgres.MaterializedWithNoData.Value,
	}
}

type yamlAddGuard struct {
	IfNotExists *bool `yaml:"if_not_exists"`
}

type yamlDropGuard struct {
	IfExists *bool `yaml:"if_exists"`
	Cascade  *bool `yaml:"cascade"`
}

type yamlMaterialized struct {
	WithNoData *bool `yaml:"with_no_data"`
}

func (d yamlDiff) statementClauses(cfg *DiffConfig) {
	assign := func(out *ConfigBool, value *bool) {
		if value != nil {
			*out = ConfigBool{Value: *value, Set: true}
		}
	}
	assign(&cfg.Guards.AddTableIfNotExists, d.AddTable.IfNotExists)
	assign(&cfg.Guards.AddColumnIfNotExists, d.AddColumn.IfNotExists)
	assign(&cfg.Guards.AddIndexIfNotExists, d.AddIndex.IfNotExists)
	assign(&cfg.Guards.DropTableIfExists, d.DropTable.IfExists)
	assign(&cfg.Guards.DropTableCascade, d.DropTable.Cascade)
	assign(&cfg.Postgres.MaterializedWithNoData, d.Materialized.WithNoData)
}

// withoutEnvStatements keeps a top-level dialect block from undoing a nearer
// unlabeled request. A false value is just as explicit as a true one.
func (v DialectDiffValues) withoutEnvStatements(env DiffConfig) DialectDiffValues {
	clearOverride := func(setting *ConfigBool, nearer ConfigBool) {
		if nearer.Set {
			*setting = ConfigBool{}
		}
	}
	clearOverride(&v.Guards.AddTableIfNotExists, env.Guards.AddTableIfNotExists)
	clearOverride(&v.Guards.AddColumnIfNotExists, env.Guards.AddColumnIfNotExists)
	clearOverride(&v.Guards.AddIndexIfNotExists, env.Guards.AddIndexIfNotExists)
	clearOverride(&v.Guards.DropTableIfExists, env.Guards.DropTableIfExists)
	clearOverride(&v.Guards.DropTableCascade, env.Guards.DropTableCascade)
	clearOverride(&v.Postgres.NotNullLockSafe, env.Postgres.NotNullLockSafe)
	clearOverride(&v.Postgres.MaterializedLockSafe, env.Postgres.MaterializedLockSafe)
	clearOverride(&v.Postgres.MaterializedWithNoData, env.Postgres.MaterializedWithNoData)
	return v
}
