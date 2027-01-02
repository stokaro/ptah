package schemacensus

import (
	"github.com/go-extras/go-kit/must"

	"ptah.run/core/schemaext"
	"ptah.run/core/schemamodel"
	"ptah.run/dialect/clickhouse/chschema"
)

func dictionaryFixture() schemamodel.Database {
	db := oneTable("T", schemamodel.Table{Name: "t", Schema: "app"},
		schemamodel.Field{StructName: "T", Name: "n", Type: "String"})
	db.Schemas = []schemamodel.Schema{{Name: "app"}}
	db.Dictionaries = []schemaext.Dictionary{{
		Schema: "app", Name: "names", Attributes: "id Int64, n String", Key: "id",
		Source: "CLICKHOUSE(DB 'app' TABLE 't')", Layout: "HASHED()", Lifetime: "300",
	}}
	return db
}

func projectionFixture() schemamodel.Database {
	return oneTable("T", schemamodel.Table{Name: "t", ProjectionsStated: true,
		Projections: []schemaext.TableProjection{{Name: "by_date", Definition: "(SELECT d, count() GROUP BY d)"}},
	}, schemamodel.Field{StructName: "T", Name: "d", Type: "Date"})
}

func assumptionFixture() schemamodel.Database {
	return oneTable("T", schemamodel.Table{Name: "t", AssumptionsStated: true,
		Assumptions: []schemaext.TableAssumption{{Name: "positive", Expression: "n > 0"}},
	}, schemamodel.Field{StructName: "T", Name: "n", Type: "Int32"})
}

func databaseEngineFixture() schemamodel.Database {
	db := oneTable("T", schemamodel.Table{Name: "t", Schema: "app"}, schemamodel.Field{StructName: "T", Name: "n", Type: "Int32"})
	db.Schemas = []schemamodel.Schema{{Name: "app", Engine: "Memory"}}
	return db
}

func tableClickHouseSettingsFixture() schemamodel.Database {
	settings := &chschema.DesiredTable{
		Engine:      chschema.Setting{State: chschema.Explicit, Value: "ReplacingMergeTree(version)"},
		OrderBy:     chschema.Setting{State: chschema.Explicit, Value: "id, ts"},
		PrimaryKey:  chschema.Setting{State: chschema.Explicit, Value: "id"},
		PartitionBy: chschema.Setting{State: chschema.Explicit, Value: "toYYYYMM(ts)"},
		SampleBy:    chschema.Setting{State: chschema.Explicit, Value: "id"},
		TTL:         chschema.Setting{State: chschema.Explicit, Value: "ts + INTERVAL 7 DAY"},
		Settings:    chschema.Setting{State: chschema.Explicit, Value: "index_granularity = 4096"},
	}
	return oneTable("Events", schemamodel.Table{Name: "events", Facets: must.Must(must.Must(schemaext.NewFacets(settings)).WithTargetScope(chschema.TableKind, "clickhouse"))},
		schemamodel.Field{StructName: "Events", Name: "ts", Type: "DateTime"},
		schemamodel.Field{StructName: "Events", Name: "version", Type: "UInt64"},
	)
}

// columnClickHouseStorageFixture declares a column's codec and TTL as the
// owner's typed facet, bound to ClickHouse. The TTL reads a column no key reads,
// because the server refuses a TTL on a key column.
func columnClickHouseStorageFixture() schemamodel.Database {
	storage := &chschema.DesiredColumn{Codec: "ZSTD(3)", TTL: "ts + INTERVAL 1 DAY"}
	return oneTable("Events", schemamodel.Table{Name: "events"},
		schemamodel.Field{StructName: "Events", FieldName: "TS", Name: "ts", Type: "DateTime"},
		schemamodel.Field{
			StructName: "Events", FieldName: "V", Name: "v", Type: "INTEGER", Nullable: true,
			Facets: must.Must(must.Must(schemaext.NewFacets(storage)).WithTargetScope(chschema.ColumnKind, "clickhouse")),
		},
	)
}

// indexClickHouseSettingsFixture declares a skipping index's settings as the
// owner's typed facet, the shape source decoding produces, so the census
// measures each setting of the model.
func indexClickHouseSettingsFixture() schemamodel.Database {
	db := indexedTable()
	settings := &chschema.DesiredIndex{
		IndexType:   chschema.Setting{State: chschema.Explicit, Value: "bloom_filter(0.01)"},
		Granularity: chschema.GranularitySetting{State: chschema.Explicit, Value: 4},
	}
	db.Indexes = []schemamodel.Index{{
		StructName: "T", Name: "idx_t_s", TableName: "t", Fields: []string{"s"},
		Facets: must.Must(must.Must(schemaext.NewFacets(settings)).WithTargetScope(chschema.IndexKind, "clickhouse")),
	}}
	return db
}

// matViewRefreshFixture declares a materialized view's refresh schedule as the
// owner's typed facet, every clause set, so the census measures each one.
func matViewRefreshFixture() schemamodel.Database {
	return refreshedViewFixture(chschema.Schedule{
		Mode: chschema.RefreshEvery, Interval: "1 HOUR", Offset: "5 MINUTE",
		Randomize: "1 MINUTE", Append: true, DependsOn: []string{"other"},
	})
}

// matViewRefreshAfterFixture declares an AFTER schedule. OFFSET belongs to
// EVERY alone, so the fixture with every clause set cannot hold another mode,
// and this one carries the mode the census changes.
func matViewRefreshAfterFixture() schemamodel.Database {
	return refreshedViewFixture(chschema.Schedule{Mode: chschema.RefreshAfter, Interval: "1 HOUR"})
}

// refreshedViewFixture declares one materialized view with schedule. It
// records the refresh coverage every source that states schedules records, so
// the comparison reads the schedule rather than refusing it as not inspected.
func refreshedViewFixture(schedule chschema.Schedule) schemamodel.Database {
	db := oneTable("T", schemamodel.Table{Name: "t"})
	db.MaterializedViews = []schemamodel.MaterializedView{{
		StructName: "MV", Name: "daily", Body: "SELECT id FROM t",
		Facets: must.Must(must.Must(schemaext.NewFacets(&chschema.DesiredRefresh{Schedule: schedule})).
			WithTargetScope(chschema.RefreshKind, "clickhouse")),
	}}
	db.FeatureCoverage = must.Must(chschema.RefreshCoverage(schemaext.Desired, schemaext.Knowledge{State: schemaext.Complete}, nil))
	return db
}

// matViewTargetFixture declares a materialized view that sends its rows to a
// table of another database, every part of the target set, so the census
// measures each one. It records the coverage a SQL document records, which
// states every view's storage.
func matViewTargetFixture() schemamodel.Database {
	return storedViewFixture(chschema.DesiredViewStorage{ViewTarget: chschema.ViewTarget{Schema: "archive", Table: "t"}})
}

// matViewStorageFixture declares a materialized view that states the columns and
// every clause of the table it keeps its rows in, a primary key other than the sorting key
// among them, so the census measures each one.
func matViewStorageFixture() schemamodel.Database {
	return storedViewFixture(chschema.DesiredViewStorage{Inner: &chschema.InnerStorage{
		Columns: "`id` UInt64, `day` Date",
		Engine:  "ReplacingMergeTree", OrderBy: "(id, day)", PrimaryKey: "id", PartitionBy: "toYYYYMM(day)",
		SampleBy: "id", TTL: "day + toIntervalDay(1)", Settings: "index_granularity = 4096",
	}})
}

// viewColumnsFixture keeps a column type on a plain view independently
// of the type its query supplies.
func viewColumnsFixture() schemamodel.Database {
	db := oneTable("T", schemamodel.Table{Name: "t"})
	storage := &chschema.DesiredViewStorage{PlainColumns: "`id` UInt64"}
	db.Views = []schemamodel.View{{
		StructName: "V", Name: "daily", Body: "SELECT id FROM t",
		Facets: must.Must(must.Must(schemaext.NewFacets(storage)).WithTargetScope(chschema.ViewStorageKind, "clickhouse")),
	}}
	db.FeatureCoverage = must.Must(chschema.ViewStorageCoverage(schemaext.Desired, schemaext.Knowledge{State: schemaext.Complete}, nil))
	return db
}

// viewDefinerFixture declares a plain view that runs with the rights of a named
// account.
func viewDefinerFixture() schemamodel.Database {
	db := oneTable("T", schemamodel.Table{Name: "t"})
	db.Views = []schemamodel.View{{StructName: "V", Name: "daily", Body: "SELECT id FROM t", Facets: definerFacets()}}
	db.FeatureCoverage = must.Must(chschema.ViewSecurityCoverage(schemaext.Desired, schemaext.Knowledge{State: schemaext.Complete}, nil))
	return db
}

// matViewDefinerFixture is [viewDefinerFixture] for a materialized view.
func matViewDefinerFixture() schemamodel.Database {
	db := oneTable("T", schemamodel.Table{Name: "t"})
	db.MaterializedViews = []schemamodel.MaterializedView{{StructName: "MV", Name: "daily", Body: "SELECT id FROM t", Facets: definerFacets()}}
	db.FeatureCoverage = must.Must(chschema.ViewSecurityCoverage(schemaext.Desired, schemaext.Knowledge{State: schemaext.Complete}, nil))
	return db
}

func definerFacets() schemaext.Facets {
	security := &chschema.DesiredViewSecurity{ViewSecurity: chschema.ViewSecurity{Mode: chschema.SecurityDefiner, Definer: "reporting"}}
	return must.Must(must.Must(schemaext.NewFacets(security)).WithTargetScope(chschema.ViewSecurityKind, "clickhouse"))
}

// storedViewFixture declares one materialized view with storage.
func storedViewFixture(storage chschema.DesiredViewStorage) schemamodel.Database {
	db := oneTable("T", schemamodel.Table{Name: "t"})
	db.MaterializedViews = []schemamodel.MaterializedView{{
		StructName: "MV", Name: "daily", Body: "SELECT id FROM t",
		Facets: must.Must(must.Must(schemaext.NewFacets(&storage)).WithTargetScope(chschema.ViewStorageKind, "clickhouse")),
	}}
	db.FeatureCoverage = must.Must(chschema.ViewStorageCoverage(schemaext.Desired, schemaext.Knowledge{State: schemaext.Complete}, nil))
	return db
}

// tableRowPolicyFixture declares a restrictive row policy for named users on a
// table, every declared field set, so the census measures each one. The
// normalized filter is the server's spelling a live comparison attaches; the
// statement writes the declared filter, which is why ablating it moves
// nothing.
func tableRowPolicyFixture() schemamodel.Database {
	db := oneTable("T", schemamodel.Table{Name: "t"})
	filter, normalized := "tenant=1", "tenant = 1"
	db.FeatureObjects = must.Must(schemaext.NewObjects(must.Must(chschema.DesiredRowPolicyObject(chschema.RowPolicyRef("", "t", "tenant_rows"),
		chschema.DesiredRowPolicy{Filter: &filter, NormalizedFilter: &normalized, Composition: chschema.Restrictive,
			Roles: chschema.RoleSelection{Names: []string{"reader", "analyst"}}, StructName: "T"}))))
	db.FeatureCoverage = must.Must(chschema.RowPolicyCoverage(schemaext.Desired, schemaext.Knowledge{State: schemaext.Complete}, nil))
	return db
}

// workloadEntityFixture declares a disk resource, a root workload and a child
// workload whose setting names the resource, so every field of a resource, a
// workload and a setting is populated once.
func workloadEntityFixture() schemamodel.Database {
	db := oneTable("T", schemamodel.Table{Name: "t"})
	entity := func(name string, value chschema.WorkloadEntity) schemaext.Object {
		return must.Must(chschema.DesiredWorkloadEntityObject(chschema.WorkloadEntityRef(name), chschema.DesiredWorkloadEntity{WorkloadEntity: value}))
	}
	db.FeatureObjects = must.Must(schemaext.NewObjects(
		entity("disk_read", chschema.WorkloadEntity{Resource: &chschema.Resource{Clauses: []chschema.ResourceClause{{Access: chschema.DiskRead, Disk: "s3"}}}}),
		entity("all", chschema.WorkloadEntity{Workload: &chschema.Workload{}}),
		entity("production", chschema.WorkloadEntity{Workload: &chschema.Workload{
			Parent:   "all",
			Settings: []chschema.WorkloadSetting{{Name: "weight", Value: "9", Resource: "disk_read"}},
		}}),
	))
	db.FeatureCoverage = must.Must(chschema.WorkloadEntityCoverage(schemaext.Desired, schemaext.Knowledge{State: schemaext.Complete}, nil))
	return db
}

// tableRowPolicyAllExceptFixture applies a policy to every user but one, the
// selection the named-list fixture cannot measure.
func tableRowPolicyAllExceptFixture() schemamodel.Database {
	db := oneTable("T", schemamodel.Table{Name: "t"})
	filter := "tenant = 1"
	db.FeatureObjects = must.Must(schemaext.NewObjects(must.Must(chschema.DesiredRowPolicyObject(chschema.RowPolicyRef("", "t", "tenant_rows"),
		chschema.DesiredRowPolicy{Filter: &filter, Roles: chschema.RoleSelection{All: true, Except: []string{"admin"}}}))))
	db.FeatureCoverage = must.Must(chschema.RowPolicyCoverage(schemaext.Desired, schemaext.Knowledge{State: schemaext.Complete}, nil))
	return db
}
