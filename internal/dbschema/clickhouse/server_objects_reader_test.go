package clickhouse_test

import (
	"crypto/sha256"
	"database/sql/driver"
	"encoding/hex"
	"regexp"
	"strings"
	"testing"

	clickhousedriver "github.com/ClickHouse/clickhouse-go/v2"
	qt "github.com/frankban/quicktest"
	"github.com/go-extras/go-kit/must"

	"ptah.run/catalog"
	"ptah.run/core/objectidentity"
	"ptah.run/core/platform"
	"ptah.run/core/platform/capability"
	"ptah.run/core/platform/identifier"
	"ptah.run/core/schemaext"
	"ptah.run/dialect/clickhouse/chcollection"
	"ptah.run/dialect/clickhouse/chprofile"
	"ptah.run/dialect/clickhouse/chschema"
	"ptah.run/internal/dbschema/clickhouse"
	"ptah.run/internal/dbschema/dbtest"
	"ptah.run/internal/readscope"
)

// serverObjects is what a server answers about its settings profiles and named
// collections. A nil answer is the one of a server that holds none.
type serverObjects struct {
	profiles    [][]driver.Value
	elements    [][]driver.Value
	refusal     error
	columns     []string
	collections func(salt string) [][]driver.Value
	// sees is what CHECK GRANT answers about every named collection, and
	// unchecked the error of a release without the statement.
	sees      uint8
	unchecked error
}

var saltOfQuery = regexp.MustCompile(`concat\('([^']+)', v\)`)

func answerServerObjects(server serverObjects, sent *[]string) dbtest.QueryHandler {
	return func(query string, args []driver.NamedValue) (dbtest.QueryResult, error) {
		*sent = append(*sent, query)
		rows := func(values []string) [][]driver.Value {
			result := make([][]driver.Value, len(values))
			for i, value := range values {
				result[i] = []driver.Value{value}
			}
			return result
		}
		switch {
		case strings.Contains(query, "FROM system.settings_profiles"):
			return dbtest.QueryResult{Columns: []string{"name", "storage", "all", "list", "except"}, Rows: server.profiles}, nil
		case strings.Contains(query, "FROM system.settings_profile_elements"):
			return dbtest.QueryResult{Columns: []string{"profile", "inherit", "setting", "value", "min", "max", "writability", "type"}, Rows: server.elements}, server.refusal
		case strings.Contains(query, "table = 'named_collections'"):
			return dbtest.QueryResult{Columns: []string{"name"}, Rows: rows(server.columns)}, nil
		case query == "CHECK GRANT SHOW NAMED COLLECTIONS ON *":
			return dbtest.QueryResult{Columns: []string{"result"}, Rows: [][]driver.Value{{server.sees}}}, server.unchecked
		case strings.Contains(query, "FROM system.named_collections"):
			return dbtest.QueryResult{Columns: []string{"name", "source", "create_query", "keys", "digests"},
				Rows: server.collections(saltOfQuery.FindStringSubmatch(query)[1])}, nil
		default:
			return clickHouseViewReaderQuery(query, args)
		}
	}
}

func noCollections(string) [][]driver.Value { return nil }

func readServerObjects(c *qt.C, server serverObjects) (*catalog.Database, []string) {
	c.Helper()
	var sent []string
	db := dbtest.Open(c, answerServerObjects(server, &sent))
	schema, err := clickhouse.NewClickHouseReaderWithCapabilities(db.SQL, "analytics", "24.10.4.191", capability.ClickHouse24()).ReadSchemaContext(c.Context())
	c.Assert(err, qt.IsNil)
	return schema, sent
}

func TestReaderReadSchema_ReadsSettingsProfiles(t *testing.T) {
	c := qt.New(t)
	none := make([]string, 0)
	schema, _ := readServerObjects(c, serverObjects{
		profiles: [][]driver.Value{{"analyst", "local_directory", uint8(0), []string{"r", "a b"}, none}, {"default", "users_xml", uint8(0), none, none}},
		elements: [][]driver.Value{
			{"analyst", "", "max_threads", "4", "1", nil, "", "MaxThreads"},
			{"analyst", "default", "", nil, nil, nil, "", nil},
			{"analyst", "", "max_threads", nil, nil, nil, "CONST", "MaxThreads"},
			{"analyst", "", "log_comment", "007", nil, nil, "", "String"},
			{"analyst", "", "allow_ddl", "0", nil, nil, "", "Bool"},
			{"analyst", "", "SQL_number", "UInt64_5", nil, nil, "", nil},
			{"analyst", "", "SQL_text", "'5'", nil, nil, "", nil},
			{"analyst", "", "load_balancing", "random", nil, nil, "WRITABLE", "LoadBalancing"},
			{"default", "", "max_threads", "1", nil, nil, "", "MaxThreads"},
		},
		sees: 1, collections: noCollections,
	})

	held, found, err := schema.FeatureObjects.Get(chprofile.Ref("analyst"))
	c.Assert(err, qt.IsNil)
	c.Assert(found, qt.IsTrue)
	c.Assert(held.Value, qt.DeepEquals, &chprofile.Observed{InheritLast: true, Definition: chprofile.Definition{
		Inherit: []string{"default"}, To: chschema.RoleSelection{Names: []string{"r", "a b"}, Except: none},
		Settings: []chprofile.Setting{
			{Name: "max_threads", Value: "4", Min: "1", Writability: chprofile.Const},
			{Name: "log_comment", Value: "'007'"},
			{Name: "allow_ddl", Value: "false"},
			{Name: "SQL_number", Value: "5"},
			{Name: "SQL_text", Value: "'5'"},
			{Name: "load_balancing", Value: "'random'", Writability: chprofile.Writable},
		},
	}})

	configured := schema.FeatureCoverage.Lookup(chprofile.Kind, chprofile.Ref("default"))
	c.Assert(configured.State, qt.Equals, schemaext.Uninspected)
	c.Assert(configured.Reason, qt.Contains, "a configuration file of the server defines this settings profile")
	c.Assert(schema.FeatureObjects.Has(chprofile.Ref("default")), qt.IsFalse)
	c.Assert(schema.FeatureCoverage.Lookup(chprofile.Kind, chprofile.Ref("missing")).State, qt.Equals, schemaext.Complete)
}

func TestReaderReadSchema_LeavesSettingsProfilesUninspectedWithoutThePrivilege(t *testing.T) {
	c := qt.New(t)
	schema, _ := readServerObjects(c, serverObjects{
		refusal: &clickhousedriver.Exception{Code: 497, Name: "ACCESS_DENIED", Message: "reader: Not enough privileges."},
		sees:    1, collections: noCollections,
	})

	known := schema.FeatureCoverage.Lookup(chprofile.Kind, chprofile.Ref("analyst"))
	c.Assert(known.State, qt.Equals, schemaext.Uninspected)
	c.Assert(known.Reason, qt.Contains, "system.settings_profile_elements")
	_, limited := schema.NotDescribed.Limit(chprofile.NotDescribed)
	c.Assert(limited, qt.IsTrue)
}

func saltedDigestOf(salt, text string) string {
	sum := sha256.Sum256([]byte(salt + text))
	return hex.EncodeToString(sum[:])
}

func TestReaderReadSchema_ReadsNamedCollectionsWithoutTheirValues(t *testing.T) {
	c := qt.New(t)
	schema, sent := readServerObjects(c, serverObjects{
		columns: []string{"name", "collection", "source", "create_query"}, sees: 1,
		collections: func(salt string) [][]driver.Value {
			return [][]driver.Value{
				{"db", "SQL", "CREATE NAMED COLLECTION db AS host = 'h', password = '[HIDDEN]' NOT OVERRIDABLE", []string{"host", "password"},
					[]string{saltedDigestOf(salt, "h"), saltedDigestOf(salt, "[HIDDEN]")}},
				{"from_file", "CONFIG", "", []string{"k"}, []string{saltedDigestOf(salt, "v")}},
			}
		},
	})

	held, found, err := schema.FeatureObjects.Get(chcollection.Ref("db"))
	c.Assert(err, qt.IsNil)
	c.Assert(found, qt.IsTrue)
	c.Assert(held.Value.Equal(&chcollection.Observed{Items: []chcollection.Held{{Key: "host"}, {Key: "password", Overridable: new(false)}}}), qt.IsTrue)
	c.Assert(schema.FeatureObjects.Has(chcollection.Ref("from_file")), qt.IsFalse)
	c.Assert(schema.UnmodeledObjects, qt.HasLen, 0)
	c.Assert(schema.FeatureCoverage.Lookup(chcollection.Kind, chcollection.Ref("from_file")).Reason, qt.Contains, "a configuration file of the server defines this named collection")
	c.Assert(schema.FeatureCoverage.Lookup(chcollection.Kind, chcollection.Ref("missing")).State, qt.Equals, schemaext.Complete)
	for _, statement := range sent {
		c.Assert(statement, qt.Not(qt.Matches), `(?s).*SELECT[^(]*\bcollection\b.*FROM system\.named_collections.*`)
	}
}

// A value the server shows is compared with the declared one. The digest of a
// value the server hides says nothing about it, so the comparison leaves the value
// alone and names its key.
func TestReaderReadSchema_ComparesOnlyTheCollectionValuesTheServerShows(t *testing.T) {
	c := qt.New(t)
	schema, _ := readServerObjects(c, serverObjects{
		columns: []string{"name", "collection", "source", "create_query"}, sees: 1,
		collections: func(salt string) [][]driver.Value {
			return [][]driver.Value{{"db", "SQL", "CREATE NAMED COLLECTION db AS host = 'h', password = '[HIDDEN]', port = '1'",
				[]string{"host", "password", "port"}, []string{saltedDigestOf(salt, "h"), saltedDigestOf(salt, "[HIDDEN]"), saltedDigestOf(salt, "1")}}}
		},
	})
	declared := must.Must(chcollection.DesiredObject("db", &chcollection.Desired{Items: []chcollection.Item{
		chcollection.NewItem("host", "other"), chcollection.NewItem("password", "rotated"), chcollection.NewItem("port", "1"),
	}}))

	compared, err := chcollection.CompareService{}.CompareObjects(c.Context(), schemaext.ObjectComparisonRequest{
		Target: platform.ClickHouse, Identifiers: identifier.ForDialect(platform.ClickHouse), Kinds: []schemaext.Kind{chcollection.Kind},
		Desired: schemaext.ObjectState{Objects: must.Must(schemaext.NewObjects(declared))},
		Current: schemaext.ObjectState{Objects: schema.FeatureObjects, Coverage: schema.FeatureCoverage.SelectKinds([]schemaext.Kind{chcollection.Kind})},
	})

	c.Assert(err, qt.IsNil)
	c.Assert(compared.Changes, qt.HasLen, 1)
	change := compared.Changes[0].Value.(*chcollection.Change)
	c.Assert(change.Set, qt.DeepEquals, []string{"host"})
	c.Assert(change.NotCompared, qt.Contains, "the server does not show this account the values of password")
}

// A 24.10 server shows neither where a collection comes from nor its flags, and
// cannot say whether the account sees every one.
func TestReaderReadSchema_ReadsNamedCollectionsOfAnOlderRelease(t *testing.T) {
	c := qt.New(t)
	schema, sent := readServerObjects(c, serverObjects{
		columns: []string{"name", "collection"}, unchecked: &clickhousedriver.Exception{Code: 62, Name: "SYNTAX_ERROR"},
		collections: func(salt string) [][]driver.Value {
			return [][]driver.Value{{"db", "", "", []string{"host"}, []string{saltedDigestOf(salt, "h")}}}
		},
	})

	held, _, err := schema.FeatureObjects.Get(chcollection.Ref("db"))
	c.Assert(err, qt.IsNil)
	c.Assert(held.Value.Equal(&chcollection.Observed{Items: []chcollection.Held{{Key: "host"}}, Flagless: true}), qt.IsTrue)
	c.Assert(strings.Join(sent, "\n"), qt.Not(qt.Contains), "toString(source)")
	c.Assert(schema.UnmodeledObjects, qt.HasLen, 1)
	c.Assert(schema.UnmodeledObjects[0].Name, qt.Equals, "db")
	c.Assert(schema.UnmodeledObjects[0].PropertyOf, qt.Equals, "named_collection")
	c.Assert(schema.UnmodeledObjects[0].Reason, qt.Contains, "a configuration file of the server defines it")
	c.Assert(schema.FeatureCoverage.Lookup(chcollection.Kind, chcollection.Ref("missing")).State, qt.Equals, schemaext.Complete)
}

// A collection the run created is none of a configuration file, whatever the
// server shows of it.
func TestReaderReadSchema_KnowsTheOriginOfACollectionTheRunCreated(t *testing.T) {
	c := qt.New(t)
	var sent []string
	db := dbtest.Open(c, answerServerObjects(serverObjects{
		columns: []string{"name", "collection"}, unchecked: &clickhousedriver.Exception{Code: 62, Name: "SYNTAX_ERROR"},
		collections: func(salt string) [][]driver.Value {
			return [][]driver.Value{{"created", "", "", []string{"k"}, []string{saltedDigestOf(salt, "v")}}, {"held", "", "", []string{"k"}, []string{saltedDigestOf(salt, "v")}}}
		},
	}, &sent))
	ctx := readscope.RunCreated(c.Context(), func(subject objectidentity.ID) bool { return subject.Key() == chcollection.Ref("created").Key() })

	schema, err := clickhouse.NewClickHouseReaderWithCapabilities(db.SQL, "analytics", "24.10.4.191", capability.ClickHouse24()).ReadSchemaContext(ctx)

	c.Assert(err, qt.IsNil)
	c.Assert(schema.FeatureObjects.Has(chcollection.Ref("created")), qt.IsTrue)
	c.Assert(schema.UnmodeledObjects, qt.HasLen, 1)
	c.Assert(schema.UnmodeledObjects[0].Name, qt.Equals, "held")
}

// The server lists only the collections an account may see and says nothing of
// the others, so the privilege decides whether the list is whole.
func TestReaderReadSchema_LeavesNamedCollectionsUninspectedWithoutThePrivilege(t *testing.T) {
	c := qt.New(t)
	schema, _ := readServerObjects(c, serverObjects{collections: noCollections})

	known := schema.FeatureCoverage.Lookup(chcollection.Kind, chcollection.Ref("missing"))
	c.Assert(known.State, qt.Equals, schemaext.Uninspected)
	c.Assert(known.Reason, qt.Contains, "SHOW NAMED COLLECTIONS")
	_, limited := schema.NotDescribed.Limit(chcollection.NotDescribed)
	c.Assert(limited, qt.IsTrue)
}
