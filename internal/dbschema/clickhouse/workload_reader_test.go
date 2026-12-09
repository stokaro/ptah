package clickhouse_test

import (
	"database/sql/driver"
	"fmt"
	"strings"
	"testing"

	clickhousedriver "github.com/ClickHouse/clickhouse-go/v2"
	qt "github.com/frankban/quicktest"

	"ptah.run/core/objectidentity"
	"ptah.run/core/platform/capability"
	"ptah.run/core/schemaext"
	"ptah.run/dialect/clickhouse/chschema"
	"ptah.run/internal/dbschema/clickhouse"
	"ptah.run/internal/dbschema/dbtest"
)

// workloadCatalogs is what a server answers about its workload entities: how
// many of the two catalogs system.tables lists to the account, and the rows of
// each catalog, or the error a read of either returns.
type workloadCatalogs struct {
	listed    uint64
	resources [][]driver.Value
	workloads [][]driver.Value
	refusal   error
}

// answerWorkloadCatalogs answers the workload entity reads from server, and
// every other statement as a database of views does. It records each workload
// entity statement in sent, so a test can tell a read that asked nothing.
func answerWorkloadCatalogs(server workloadCatalogs, sent *[]string) dbtest.QueryHandler {
	return func(query string, args []driver.NamedValue) (dbtest.QueryResult, error) {
		columns := []string{"name", "create_query"}
		switch {
		case strings.Contains(query, "name IN ('resources', 'workloads')"):
			*sent = append(*sent, query)
			return dbtest.QueryResult{Columns: []string{"count()"}, Rows: [][]driver.Value{{server.listed}}}, nil
		case strings.Contains(query, "FROM system.resources"), strings.Contains(query, "FROM system.workloads"):
			*sent = append(*sent, query)
			if server.refusal != nil {
				return dbtest.QueryResult{}, server.refusal
			}
			rows := server.workloads
			if strings.Contains(query, "FROM system.resources") {
				rows = server.resources
			}
			return dbtest.QueryResult{Columns: columns, Rows: rows}, nil
		default:
			return clickHouseViewReaderQuery(query, args)
		}
	}
}

// readWorkloadEntities reads a database through a server of version and
// capabilities that answers server.
func readWorkloadEntities(c *qt.C, version string, caps capability.Capabilities, server workloadCatalogs) (schemaext.Objects, schemaext.Coverage, []string) {
	c.Helper()
	var sent []string
	db := dbtest.Open(c, answerWorkloadCatalogs(server, &sent))
	schema, err := clickhouse.NewClickHouseReaderWithCapabilities(db.SQL, "analytics", version, caps).ReadSchemaContext(c.Context())
	c.Assert(err, qt.IsNil)
	entities := schema.FeatureObjects.Select(func(ref objectidentity.ID) bool {
		return ref.Kind == objectidentity.Kind(chschema.WorkloadEntityKind)
	})
	return entities, schema.FeatureCoverage, sent
}

// TestReaderReadSchema_RecordsNoWorkloadEntitiesBefore2411 reads ClickHouse
// 24.10, which has no workload entities: the read asks neither catalog and
// records the kind as complete, the set empty and fully read, so a lowering
// of the read refuses nothing and a declared entity is refused by the
// comparison from the server's capabilities.
func TestReaderReadSchema_RecordsNoWorkloadEntitiesBefore2411(t *testing.T) {
	c := qt.New(t)

	objects, coverage, sent := readWorkloadEntities(c, "24.10.4.191", capability.ClickHouse24(), workloadCatalogs{})

	c.Assert(sent, qt.HasLen, 0)
	c.Assert(objects.Len(), qt.Equals, 0)
	c.Assert(coverage.Lookup(chschema.WorkloadEntityKind, chschema.WorkloadEntityRef("team")), qt.DeepEquals,
		schemaext.Knowledge{State: schemaext.Complete})
	c.Assert(coverage.SubjectRecords(), qt.HasLen, 0)
}

// TestReaderReadSchema_ReadsWorkloadEntities reads both catalogs of a server
// whose account sees them: each row is an observed entity and the kind is
// complete.
func TestReaderReadSchema_ReadsWorkloadEntities(t *testing.T) {
	c := qt.New(t)

	objects, coverage, sent := readWorkloadEntities(c, "26.11.9.22", capability.ClickHouse2611(), workloadCatalogs{
		listed:    2,
		resources: [][]driver.Value{{"io", "CREATE RESOURCE io (READ DISK default)"}},
		workloads: [][]driver.Value{{"all", "CREATE WORKLOAD `all`"}},
	})

	c.Assert(sent, qt.HasLen, 3)
	all, err := objects.All()
	c.Assert(err, qt.IsNil)
	c.Assert(all, qt.HasLen, 2)
	c.Assert(all[0].Ref, qt.DeepEquals, chschema.WorkloadEntityRef("all"))
	c.Assert(all[1].Ref, qt.DeepEquals, chschema.WorkloadEntityRef("io"))
	c.Assert(coverage.Lookup(chschema.WorkloadEntityKind, chschema.WorkloadEntityRef("team")), qt.DeepEquals,
		schemaext.Knowledge{State: schemaext.Complete})
}

// TestReaderReadSchema_LeavesWorkloadEntitiesUninspectedForARestrictedAccount
// reads a server of 24.11 or later, where both catalogs exist, through an
// account system.tables lists fewer of them to. Measured on 24.11.5, 25.8.33
// and 26.11.9: an account granted SELECT on its own database alone counts
// neither. The kind is not inspected rather than one the server cannot hold,
// and the read asks no catalog.
func TestReaderReadSchema_LeavesWorkloadEntitiesUninspectedForARestrictedAccount(t *testing.T) {
	for _, listed := range []uint64{0, 1} {
		t.Run(fmt.Sprintf("%d listed", listed), func(t *testing.T) {
			c := qt.New(t)

			objects, coverage, sent := readWorkloadEntities(c, "24.11.5.49", capability.ClickHouse2411(), workloadCatalogs{listed: listed})

			c.Assert(sent, qt.HasLen, 1)
			c.Assert(objects.Len(), qt.Equals, 0)
			c.Assert(coverage.Lookup(chschema.WorkloadEntityKind, chschema.WorkloadEntityRef("team")), qt.DeepEquals,
				schemaext.Knowledge{State: schemaext.Uninspected, Reason: fmt.Sprintf(
					"the account sees %d of system.resources and system.workloads in system.tables, "+
						"which lists a system table only to an account granted it", listed)})
		})
	}
}

// TestReaderReadSchema_LeavesWorkloadEntitiesUninspectedForARefusedRead reads
// a server whose account sees both catalogs and may not read them, code 497:
// the kind is not inspected.
func TestReaderReadSchema_LeavesWorkloadEntitiesUninspectedForARefusedRead(t *testing.T) {
	c := qt.New(t)

	objects, coverage, _ := readWorkloadEntities(c, "26.11.9.22", capability.ClickHouse2611(), workloadCatalogs{
		listed: 2, refusal: &clickhousedriver.Exception{Code: 497, Name: "ACCESS_DENIED", Message: "lowpriv: Not enough privileges."},
	})

	c.Assert(objects.Len(), qt.Equals, 0)
	c.Assert(coverage.Lookup(chschema.WorkloadEntityKind, chschema.WorkloadEntityRef("team")), qt.DeepEquals,
		schemaext.Knowledge{State: schemaext.Uninspected, Reason: "the account may not read system.resources"})
}
