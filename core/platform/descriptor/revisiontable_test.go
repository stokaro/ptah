package descriptor_test

import (
	"regexp"
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/core/platform/descriptor"
)

// withRevisionTable is a descriptor whose revision table is table.
func withRevisionTable(table descriptor.RevisionTable) descriptor.Dialect {
	described := head("alpha")
	described.RevisionTable = table
	return described
}

func TestNewRegistry_RevisionTable_HappyPath(t *testing.T) {
	tests := []struct {
		name  string
		table descriptor.RevisionTable
	}{
		{name: "no repeatable update and no query size limit", table: descriptor.RevisionTable{}},
		{name: "a repeatable update with every placeholder", table: descriptor.RevisionTable{
			RepeatableUpdate: "ALTER TABLE {table} UPDATE {assignments} WHERE {where}",
		}},
		{name: "a query size limit with its setting", table: descriptor.RevisionTable{
			QuerySizeLimit:   "SELECT 262144",
			QuerySizeSetting: "max_query_size",
		}},
		{name: "a required engine with its engine clause", table: descriptor.RevisionTable{
			EngineClause:   " ENGINE=InnoDB",
			RequiredEngine: "InnoDB",
		}},
		{name: "database engine clauses with their query and an engine clause", table: descriptor.RevisionTable{
			EngineClause:          " ENGINE = MergeTree",
			DatabaseEngineQuery:   "SELECT engine FROM system.databases WHERE name = ?",
			DatabaseEngineClauses: map[string]string{"Replicated": " ENGINE = ReplicatedMergeTree"},
		}},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			described := withRevisionTable(test.table)

			registry, err := descriptor.NewRegistry(described)

			c.Assert(err, qt.IsNil)
			got, found := registry.Lookup("alpha")
			c.Assert(found, qt.IsTrue)
			c.Assert(got.Equal(described), qt.IsTrue)
		})
	}
}

func TestNewRegistry_RevisionTable_FailurePath(t *testing.T) {
	tests := []struct {
		name  string
		table descriptor.RevisionTable
		want  string
	}{
		{
			name:  "a repeatable update with no table",
			table: descriptor.RevisionTable{RepeatableUpdate: "UPDATE t SET {assignments} WHERE {where}"},
			want:  `invalid dialect descriptor: dialect "alpha": the repeatable update "UPDATE t SET {assignments} WHERE {where}" has no {table}`,
		},
		{
			name:  "a repeatable update with no assignments",
			table: descriptor.RevisionTable{RepeatableUpdate: "UPDATE {table} SET state = 1 WHERE {where}"},
			want:  `invalid dialect descriptor: dialect "alpha": the repeatable update "UPDATE {table} SET state = 1 WHERE {where}" has no {assignments}`,
		},
		{
			name:  "a repeatable update with no condition",
			table: descriptor.RevisionTable{RepeatableUpdate: "UPDATE {table} SET {assignments}"},
			want:  `invalid dialect descriptor: dialect "alpha": the repeatable update "UPDATE {table} SET {assignments}" has no {where}`,
		},
		{
			name:  "a query size limit with no setting",
			table: descriptor.RevisionTable{QuerySizeLimit: "SELECT 262144"},
			want:  `invalid dialect descriptor: dialect "alpha": a query size limit and the setting it reads are stated together`,
		},
		{
			name:  "a required engine with no engine clause",
			table: descriptor.RevisionTable{RequiredEngine: "InnoDB"},
			want:  `invalid dialect descriptor: dialect "alpha": a required engine needs an engine clause, or every engine is refused`,
		},
		{
			name:  "a query size setting with no limit",
			table: descriptor.RevisionTable{QuerySizeSetting: "max_query_size"},
			want:  `invalid dialect descriptor: dialect "alpha": a query size limit and the setting it reads are stated together`,
		},
		{
			name: "a database engine query with no clauses",
			table: descriptor.RevisionTable{
				EngineClause:        " ENGINE = MergeTree",
				DatabaseEngineQuery: "SELECT engine FROM system.databases WHERE name = ?",
			},
			want: `invalid dialect descriptor: dialect "alpha": a database engine query and the clauses it selects are stated together`,
		},
		{
			name: "database engine clauses with no query",
			table: descriptor.RevisionTable{
				EngineClause:          " ENGINE = MergeTree",
				DatabaseEngineClauses: map[string]string{"Replicated": " ENGINE = ReplicatedMergeTree"},
			},
			want: `invalid dialect descriptor: dialect "alpha": a database engine query and the clauses it selects are stated together`,
		},
		{
			name: "database engine clauses with no engine clause",
			table: descriptor.RevisionTable{
				DatabaseEngineQuery:   "SELECT engine FROM system.databases WHERE name = ?",
				DatabaseEngineClauses: map[string]string{"Replicated": " ENGINE = ReplicatedMergeTree"},
			},
			want: `invalid dialect descriptor: dialect "alpha": database engine clauses need an engine clause for the other databases`,
		},
		{
			name: "an empty database engine clause",
			table: descriptor.RevisionTable{
				EngineClause:          " ENGINE = MergeTree",
				DatabaseEngineQuery:   "SELECT engine FROM system.databases WHERE name = ?",
				DatabaseEngineClauses: map[string]string{"Atomic": " ENGINE = MergeTree", "Replicated": " "},
			},
			want: `invalid dialect descriptor: dialect "alpha": the database engine "Replicated" has an empty engine clause`,
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)

			registry, err := descriptor.NewRegistry(withRevisionTable(test.table))

			c.Assert(err, qt.ErrorIs, descriptor.ErrInvalidDescriptor)
			c.Assert(err, qt.ErrorMatches, regexp.QuoteMeta(test.want))
			c.Assert(registry, qt.IsNil)
		})
	}
}

// TestRevisionTable_DatabaseEngineClause_HappyPath reads the clause a table
// takes in a database of each engine: the one the descriptor states for that
// engine, compared exactly, else the engine clause every other database takes.
func TestRevisionTable_DatabaseEngineClause_HappyPath(t *testing.T) {
	table := descriptor.RevisionTable{
		EngineClause:          " ENGINE = MergeTree",
		DatabaseEngineQuery:   "SELECT engine FROM system.databases WHERE name = ?",
		DatabaseEngineClauses: map[string]string{"Replicated": " ENGINE = ReplicatedMergeTree"},
	}
	tests := []struct {
		name     string
		table    descriptor.RevisionTable
		database string
		want     string
	}{
		{name: "a database engine with a clause", table: table, database: "Replicated", want: " ENGINE = ReplicatedMergeTree"},
		{name: "a database engine without one", table: table, database: "Atomic", want: " ENGINE = MergeTree"},
		{name: "the engine in another case", table: table, database: "replicated", want: " ENGINE = MergeTree"},
		{name: "no database engine read", table: table, database: "", want: " ENGINE = MergeTree"},
		{name: "a table with no database engine clauses", table: descriptor.RevisionTable{EngineClause: " ENGINE=InnoDB"}, database: "Replicated", want: " ENGINE=InnoDB"},
		{name: "a table that takes no engine", table: descriptor.RevisionTable{}, database: "Replicated", want: ""},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)

			c.Assert(test.table.DatabaseEngineClause(test.database), qt.Equals, test.want)
		})
	}
}
