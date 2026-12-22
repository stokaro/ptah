package clickhouse_test

import (
	"database/sql/driver"
	"fmt"
	"strings"
	"testing"

	clickhousedriver "github.com/ClickHouse/clickhouse-go/v2"
	qt "github.com/frankban/quicktest"

	"ptah.run/core/coverage"
	"ptah.run/core/objectidentity"
	"ptah.run/core/platform/capability"
	"ptah.run/core/schemaext"
	"ptah.run/dialect/clickhouse/chschema"
	"ptah.run/internal/dbschema/clickhouse"
	"ptah.run/internal/dbschema/dbtest"
	"ptah.run/internal/readscope"
)

// workloadCatalogs is what a server answers about its workload entities: how
// many of the two catalogs system.tables lists to the account, how many source
// columns of them system.columns lists, and the rows of each catalog, or the
// error a read of either returns.
type workloadCatalogs struct {
	listed    uint64
	sources   uint64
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
		case strings.Contains(query, "FROM system.columns") && strings.Contains(query, "name = 'source'"):
			*sent = append(*sent, query)
			return dbtest.QueryResult{Columns: []string{"count()"}, Rows: [][]driver.Value{{server.sources}}}, nil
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

// workloadRead is what a read records about workload entities: the entities,
// the feature coverage, the not-described records, and the workload entity
// statements it sent.
type workloadRead struct {
	objects      schemaext.Objects
	known        schemaext.Coverage
	notDescribed coverage.Set
	sent         []string
}

// readWorkloadEntities reads a database through a server of version and
// capabilities that answers server.
func readWorkloadEntities(c *qt.C, version string, caps capability.Capabilities, server workloadCatalogs) workloadRead {
	c.Helper()
	var sent []string
	db := dbtest.Open(c, answerWorkloadCatalogs(server, &sent))
	schema, err := clickhouse.NewClickHouseReaderWithCapabilities(db.SQL, "analytics", version, caps).ReadSchemaContext(c.Context())
	c.Assert(err, qt.IsNil)
	entities := schema.FeatureObjects.Select(func(ref objectidentity.ID) bool {
		return ref.Kind == objectidentity.Kind(chschema.WorkloadEntityKind)
	})
	return workloadRead{objects: entities, known: schema.FeatureCoverage, notDescribed: schema.NotDescribed, sent: sent}
}

// TestReaderReadSchema_RecordsNoWorkloadEntitiesBefore2411 reads ClickHouse
// 24.10, which has no workload entities: the read asks neither catalog and
// records the kind as complete, the set empty and fully read, so a lowering
// of the read refuses nothing and a declared entity is refused by the
// comparison from the server's capabilities.
func TestReaderReadSchema_RecordsNoWorkloadEntitiesBefore2411(t *testing.T) {
	c := qt.New(t)

	read := readWorkloadEntities(c, "24.10.4.191", capability.ClickHouse24(), workloadCatalogs{})

	c.Assert(read.sent, qt.HasLen, 0)
	c.Assert(read.objects.Len(), qt.Equals, 0)
	c.Assert(read.known.Lookup(chschema.WorkloadEntityKind, chschema.WorkloadEntityRef("team")), qt.DeepEquals,
		schemaext.Knowledge{State: schemaext.Complete})
	c.Assert(read.known.SubjectRecords(), qt.HasLen, 0)
	c.Assert(read.notDescribed.IsZero(), qt.IsTrue)
}

// TestReaderReadSchema_RecordsNothingForAVersionTheLadderCannotRead reads a
// server whose version the capability ladder cannot read, or a reader built
// without one. The read asks neither catalog and records nothing, so the kind
// stays not inspected: the dialect default those capabilities resolve to lacks
// the key, and a read that trusted it would claim the server holds no entity.
func TestReaderReadSchema_RecordsNothingForAVersionTheLadderCannotRead(t *testing.T) {
	for _, version := range []string{"", "not-a-version"} {
		t.Run(fmt.Sprintf("%q", version), func(t *testing.T) {
			c := qt.New(t)

			read := readWorkloadEntities(c, version, capability.ClickHouse24(), workloadCatalogs{listed: 2})

			c.Assert(read.sent, qt.HasLen, 0)
			c.Assert(read.objects.Len(), qt.Equals, 0)
			c.Assert(read.known.Lookup(chschema.WorkloadEntityKind, chschema.WorkloadEntityRef("team")).State, qt.Equals,
				schemaext.Uninspected)
			c.Assert(read.notDescribed.IsZero(), qt.IsTrue)
		})
	}
}

// TestReaderReadSchema_AsksTheLadderAboutTheServerNotThePlannedCapabilities
// reads servers whose capabilities name another release, as --server-version
// pins them. Whether the server holds workload entities is decided from its
// own version, so a 26.11 server read for a 24.10 plan asks both catalogs and
// a 24.10 server read for a 26.11 plan asks neither. A version newer than the
// newest measured line holds them too.
func TestReaderReadSchema_AsksTheLadderAboutTheServerNotThePlannedCapabilities(t *testing.T) {
	tests := []struct {
		name     string
		version  string
		caps     capability.Capabilities
		wantSent int
	}{
		{name: "26.11 server, 24.10 plan", version: "26.11.9.22", caps: capability.ClickHouse24(), wantSent: 4},
		{name: "24.10 server, 26.11 plan", version: "24.10.4.191", caps: capability.ClickHouse2611(), wantSent: 0},
		{name: "server newer than the newest measured line", version: "27.3.1.1", caps: capability.ClickHouse2611(), wantSent: 4},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)

			read := readWorkloadEntities(c, test.version, test.caps, workloadCatalogs{listed: 2})

			c.Assert(read.sent, qt.HasLen, test.wantSent)
			c.Assert(read.known.Lookup(chschema.WorkloadEntityKind, chschema.WorkloadEntityRef("team")), qt.DeepEquals,
				schemaext.Knowledge{State: schemaext.Complete})
		})
	}
}

// TestReaderReadSchema_ReadsWorkloadEntities reads both catalogs of a server
// whose account sees them: each row is an observed entity and the kind is
// complete.
func TestReaderReadSchema_ReadsWorkloadEntities(t *testing.T) {
	c := qt.New(t)

	read := readWorkloadEntities(c, "26.11.9.22", capability.ClickHouse2611(), workloadCatalogs{
		listed:    2,
		resources: [][]driver.Value{{"io", "CREATE RESOURCE io (READ DISK default)"}},
		workloads: [][]driver.Value{{"all", "CREATE WORKLOAD `all`"}},
	})

	c.Assert(read.sent, qt.HasLen, 4)
	all, err := read.objects.All()
	c.Assert(err, qt.IsNil)
	c.Assert(all, qt.HasLen, 2)
	c.Assert(all[0].Ref, qt.DeepEquals, chschema.WorkloadEntityRef("all"))
	c.Assert(all[1].Ref, qt.DeepEquals, chschema.WorkloadEntityRef("io"))
	c.Assert(read.known.Lookup(chschema.WorkloadEntityKind, chschema.WorkloadEntityRef("team")), qt.DeepEquals,
		schemaext.Knowledge{State: schemaext.Complete})
	c.Assert(read.notDescribed.IsZero(), qt.IsTrue)
}

// TestReaderReadSchema_AsksForDeclaredWorkloadEntities reads servers whose
// catalogs have the source column and servers whose catalogs do not, or do not
// show it to the account. Every read leaves out the root workload with an empty
// name, and names the source only where both catalogs show it, since a server
// refuses a column it does not have or does not grant.
func TestReaderReadSchema_AsksForDeclaredWorkloadEntities(t *testing.T) {
	tests := []struct {
		name    string
		sources uint64
		want    string
	}{
		{name: "no source", sources: 0, want: "name != ''"},
		{name: "source of one catalog", sources: 1, want: "name != ''"},
		{name: "source of both catalogs", sources: 2, want: "name != '' AND source != 'implicit'"},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)

			read := readWorkloadEntities(c, "26.12.4.14", capability.ClickHouse2611(), workloadCatalogs{listed: 2, sources: test.sources})

			c.Assert(read.sent, qt.HasLen, 4)
			c.Assert(read.sent[2:], qt.DeepEquals, []string{
				"SELECT name, create_query FROM system.resources WHERE " + test.want + " ORDER BY name",
				"SELECT name, create_query FROM system.workloads WHERE " + test.want + " ORDER BY name",
			})
		})
	}
}

// TestReaderReadSchema_LeavesWorkloadEntitiesUninspectedForARestrictedAccount
// reads a server of 24.11 or later, where both catalogs exist, through an
// account system.tables lists fewer of them to. Measured on 24.11.5, 25.8.33
// and 26.11.9: an account granted SELECT on its own database alone counts
// neither. The kind is not inspected rather than one the server cannot hold,
// the read asks no catalog, and it records `not-described workload_entity`,
// which an export of the read carries in its header.
func TestReaderReadSchema_LeavesWorkloadEntitiesUninspectedForARestrictedAccount(t *testing.T) {
	for _, listed := range []uint64{0, 1} {
		t.Run(fmt.Sprintf("%d listed", listed), func(t *testing.T) {
			c := qt.New(t)

			read := readWorkloadEntities(c, "24.11.5.49", capability.ClickHouse2411(), workloadCatalogs{listed: listed})

			c.Assert(read.sent, qt.HasLen, 1)
			c.Assert(read.objects.Len(), qt.Equals, 0)
			c.Assert(read.known.Lookup(chschema.WorkloadEntityKind, chschema.WorkloadEntityRef("team")), qt.DeepEquals,
				schemaext.Knowledge{State: schemaext.Uninspected, Reason: fmt.Sprintf(
					"the account sees %d of system.resources and system.workloads in system.tables, "+
						"which lists a system table only to an account granted it", listed)})
			c.Assert(read.notDescribed.Objects, qt.DeepEquals,
				[]coverage.Object{coverage.Refused(chschema.WorkloadEntityNotDescribed)})
		})
	}
}

// TestReaderReadSchema_LeavesWorkloadEntitiesUninspectedForARefusedRead reads
// a server whose account sees both catalogs and may not read them, code 497:
// the kind is not inspected, and the read records it as not described.
func TestReaderReadSchema_LeavesWorkloadEntitiesUninspectedForARefusedRead(t *testing.T) {
	c := qt.New(t)

	read := readWorkloadEntities(c, "26.11.9.22", capability.ClickHouse2611(), workloadCatalogs{
		listed: 2, refusal: &clickhousedriver.Exception{Code: 497, Name: "ACCESS_DENIED", Message: "lowpriv: Not enough privileges."},
	})

	c.Assert(read.objects.Len(), qt.Equals, 0)
	c.Assert(read.known.Lookup(chschema.WorkloadEntityKind, chschema.WorkloadEntityRef("team")), qt.DeepEquals,
		schemaext.Knowledge{State: schemaext.Uninspected, Reason: "the account may not read system.resources"})
	c.Assert(read.notDescribed.Objects, qt.DeepEquals,
		[]coverage.Object{coverage.Refused(chschema.WorkloadEntityNotDescribed)})
}

// heldServer is a 26.11 server holding the workload all and the resource cpu,
// whose CPU form Ptah does not model.
var heldServer = workloadCatalogs{
	listed:    2,
	resources: [][]driver.Value{{"cpu", "CREATE RESOURCE cpu (MASTER THREAD, WORKER THREAD)"}},
	workloads: [][]driver.Value{{"all", "CREATE WORKLOAD `all`"}},
}

// A snapshot told that the server held both entities before the run leaves
// them out and names them, as a checkpoint does with the entities the server
// held before its replay, rather than writing the server's entities as the
// replay's or refusing the one Ptah does not model.
func TestReaderReadSchema_LeavesOutWorkloadEntitiesTheServerHeld(t *testing.T) {
	c := qt.New(t)
	var sent []string
	db := dbtest.Open(c, answerWorkloadCatalogs(heldServer, &sent))
	held := []objectidentity.ID{chschema.WorkloadEntityRef("all"), chschema.WorkloadEntityRef("cpu")}
	ctx, leftOut := readscope.Held(c.Context(), held)

	schema, err := clickhouse.NewClickHouseReaderWithCapabilities(db.SQL, "analytics", "26.11.9.22", capability.ClickHouse2611()).
		ReadSchemaContext(readscope.Snapshot(ctx))

	c.Assert(err, qt.IsNil)
	c.Assert(leftOut.LeftOut(), qt.DeepEquals, []objectidentity.ID{chschema.WorkloadEntityRef("cpu"), chschema.WorkloadEntityRef("all")})
	c.Assert(schema.FeatureObjects.Select(func(ref objectidentity.ID) bool {
		return ref.Kind == objectidentity.Kind(chschema.WorkloadEntityKind)
	}).IsZero(), qt.IsTrue)
}

// The same snapshot without the record of what the server held refuses the
// entity Ptah does not model, naming it: nothing says the server held it.
func TestReaderReadSchema_SnapshotRefusesAWorkloadEntityItDoesNotModel(t *testing.T) {
	c := qt.New(t)
	var sent []string
	db := dbtest.Open(c, answerWorkloadCatalogs(heldServer, &sent))

	schema, err := clickhouse.NewClickHouseReaderWithCapabilities(db.SQL, "analytics", "26.11.9.22", capability.ClickHouse2611()).
		ReadSchemaContext(readscope.Snapshot(c.Context()))

	c.Assert(err, qt.ErrorIs, readscope.ErrSnapshotIncomplete)
	c.Assert(err, qt.ErrorMatches, `clickhouse: a snapshot of the database would leave out what the read could not establish: `+
		`the workload entity cpu \(.*\)`)
	c.Assert(schema, qt.IsNil)
}
