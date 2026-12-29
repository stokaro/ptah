package mssqlstorage_test

import (
	"context"
	"testing"

	qt "github.com/frankban/quicktest"
	"github.com/go-extras/go-kit/must"

	"ptah.run/core/featureplan"
	"ptah.run/core/plangraph"
	"ptah.run/core/platform"
	"ptah.run/core/platform/identifier"
	"ptah.run/core/ptaherr"
	"ptah.run/core/schemaext"
	"ptah.run/internal/mssqlstorage"
)

func observed(values ...schemaext.Value) schemaext.Objects {
	objects := make([]schemaext.Object, 0, len(values))
	for _, value := range values {
		objects = append(objects, must.Must(mssqlstorage.ObservedObject(value)))
	}
	return must.Must(schemaext.NewObjects(objects...))
}

func comparison(desired, current schemaext.Objects) schemaext.ObjectComparisonRequest {
	return schemaext.ObjectComparisonRequest{
		Target: platform.SQLServer, Identifiers: identifier.ForDialect(platform.SQLServer), Kinds: mssqlstorage.Kinds(),
		Desired: schemaext.ObjectState{Objects: desired, Coverage: must.Must(mssqlstorage.Coverage(schemaext.Desired, schemaext.Knowledge{State: schemaext.Complete}, nil))},
		Current: schemaext.ObjectState{Objects: current},
	}
}

// plan plans changes and returns the statements and the transaction mode of
// every step, in step order.
func plan(c *qt.C, changes []schemaext.ChangeRecord) ([]string, []plangraph.Transaction, error) {
	c.Helper()
	result, err := mssqlstorage.PlanService{}.PlanFeatures(context.Background(), featureplan.Request{
		Target: platform.SQLServer, Identifiers: identifier.ForDialect(platform.SQLServer), Changes: changes,
	})
	var statements []string
	var transactions []plangraph.Transaction
	for _, contribution := range result.Contributions {
		scheduled, scheduleErr := plangraph.Schedule(context.Background(), contribution)
		c.Assert(scheduleErr, qt.IsNil)
		for _, step := range scheduled.Steps {
			statements = append(statements, mssqlstorage.Statements(step.Payload.Payload.(*mssqlstorage.Operation))...)
			transactions = append(transactions, step.Transaction)
		}
	}
	return statements, transactions, err
}

var (
	hot      = mssqlstorage.DesiredFilegroup{Name: "fg_hot", Files: []mssqlstorage.File{{Name: "fg_hot_1"}}}
	hotHeld  = mssqlstorage.ObservedFilegroup{Name: "fg_hot", Files: []mssqlstorage.File{{Name: "fg_hot_1", Path: "/var/opt/mssql/data/app_fg_hot_1.ndf"}}}
	orders   = mssqlstorage.DesiredFunction{Name: "pf_orders", Input: "int", Range: "RIGHT", Values: []string{"100", "200"}}
	ordersAt = mssqlstorage.ObservedFunction{Name: "pf_orders", Input: "int", Range: "RIGHT", Values: []string{"100", "200"}}
	scheme   = mssqlstorage.DesiredScheme{Name: "ps_orders", Function: "pf_orders", Filegroups: []string{"fg_hot", "fg_hot", "PRIMARY"}}
	held     = mssqlstorage.ObservedScheme{Name: "ps_orders", Function: "pf_orders", Filegroups: []string{"fg_hot", "fg_hot", "PRIMARY"}}
)

// A declaration the database holds as declared, a file placed wherever the
// server put it included, plans nothing.
func TestCompareObjects_Synced(t *testing.T) {
	c := qt.New(t)
	desired := must.Must(schemaext.NewObjects(mssqlstorage.DeclaredFilegroup(hot), mssqlstorage.DeclaredFunction(orders), mssqlstorage.DeclaredScheme(scheme)))
	result, err := mssqlstorage.CompareService{}.CompareObjects(context.Background(), comparison(desired, observed(&hotHeld, &ordersAt, &held)))
	c.Assert(err, qt.IsNil)
	c.Assert(result.Changes, qt.HasLen, 0)
	c.Assert(result.Counts, qt.DeepEquals, []schemaext.ObjectCount{{Kind: mssqlstorage.ChangeKind, Matched: 3}})
}

// A new declaration creates the filegroup before the function and the scheme
// that names both, and the filegroup statements run outside a transaction.
func TestPlan_Creation(t *testing.T) {
	c := qt.New(t)
	desired := must.Must(schemaext.NewObjects(mssqlstorage.DeclaredScheme(scheme), mssqlstorage.DeclaredFunction(orders), mssqlstorage.DeclaredFilegroup(hot)))
	result, err := mssqlstorage.CompareService{}.CompareObjects(context.Background(), comparison(desired, schemaext.Objects{}))
	c.Assert(err, qt.IsNil)
	statements, transactions, err := plan(c, result.Changes)
	c.Assert(err, qt.IsNil)
	c.Assert(statements, qt.HasLen, 4)
	c.Assert(statements[0], qt.Equals, "ALTER DATABASE CURRENT ADD FILEGROUP [fg_hot];")
	c.Assert(statements[1], qt.Matches, `EXEC sp_executesql N'DECLARE @ptah_path .*TO FILEGROUP \[fg_hot\].*`)
	c.Assert(statements[2:], qt.DeepEquals, []string{
		"CREATE PARTITION FUNCTION [pf_orders] (int) AS RANGE RIGHT FOR VALUES (100, 200);",
		"CREATE PARTITION SCHEME [ps_orders] AS PARTITION [pf_orders] TO ([fg_hot], [fg_hot], [PRIMARY]);",
	})
	c.Assert(transactions, qt.DeepEquals, []plangraph.Transaction{plangraph.TransactionForbidden, plangraph.TransactionAllowed, plangraph.TransactionAllowed})
}

// A file added to a filegroup the database holds plans ADD FILE alone, and a
// file the declaration leaves out plans its removal.
func TestPlan_Files(t *testing.T) {
	c := qt.New(t)
	declared := mssqlstorage.DesiredFilegroup{Name: "fg_hot", Files: []mssqlstorage.File{{Name: "fg_hot_2", Path: "/data/fg_hot_2.ndf"}}}
	desired := must.Must(schemaext.NewObjects(mssqlstorage.DeclaredFilegroup(declared)))
	result, err := mssqlstorage.CompareService{}.CompareObjects(context.Background(), comparison(desired, observed(&hotHeld)))
	c.Assert(err, qt.IsNil)
	statements, _, err := plan(c, result.Changes)
	c.Assert(err, qt.IsNil)
	c.Assert(statements, qt.DeepEquals, []string{
		"ALTER DATABASE CURRENT ADD FILE (NAME = N'fg_hot_2', FILENAME = N'/data/fg_hot_2.ndf') TO FILEGROUP [fg_hot];",
		"ALTER DATABASE CURRENT REMOVE FILE [fg_hot_1];",
	})
}

// An object of a kind the declaration manages, and leaves out, is dropped,
// the scheme before the function and the filegroup it reads. The declaration
// manages each kind by declaring one other object of it.
func TestPlan_Removal(t *testing.T) {
	c := qt.New(t)
	cold := mssqlstorage.DesiredFilegroup{Name: "fg_cold", Files: []mssqlstorage.File{{Name: "fg_cold_1", Path: "/data/fg_cold_1.ndf"}}}
	coldHeld := mssqlstorage.ObservedFilegroup{Name: "fg_cold", Files: []mssqlstorage.File{{Name: "fg_cold_1", Path: "/data/fg_cold_1.ndf"}}}
	days := mssqlstorage.DesiredFunction{Name: "pf_days", Input: "int", Values: []string{"1"}}
	daysHeld := mssqlstorage.ObservedFunction{Name: "pf_days", Input: "int", Range: "LEFT", Values: []string{"1"}}
	byDay := mssqlstorage.DesiredScheme{Name: "ps_days", Function: "pf_days", Filegroups: []string{"fg_cold"}}
	byDayHeld := mssqlstorage.ObservedScheme{Name: "ps_days", Function: "pf_days", Filegroups: []string{"fg_cold"}}
	desired := must.Must(schemaext.NewObjects(mssqlstorage.DeclaredFilegroup(cold), mssqlstorage.DeclaredFunction(days), mssqlstorage.DeclaredScheme(byDay)))

	result, err := mssqlstorage.CompareService{}.CompareObjects(context.Background(),
		comparison(desired, observed(&hotHeld, &ordersAt, &held, &coldHeld, &daysHeld, &byDayHeld)))

	c.Assert(err, qt.IsNil)
	c.Assert(result.Unmanaged, qt.HasLen, 0)
	statements, _, err := plan(c, result.Changes)
	c.Assert(err, qt.IsNil)
	c.Assert(statements, qt.DeepEquals, []string{
		"DROP PARTITION SCHEME [ps_orders];",
		"ALTER DATABASE CURRENT REMOVE FILE [fg_hot_1];",
		"ALTER DATABASE CURRENT REMOVE FILEGROUP [fg_hot];",
		"DROP PARTITION FUNCTION [pf_orders];",
	})
}

// A declaration that manages filegroups, by declaring one, plans the removal
// of a filegroup it leaves out.
func TestPlan_RemovesAnUndeclaredFilegroupOfAManagedKind(t *testing.T) {
	c := qt.New(t)
	cold := mssqlstorage.DesiredFilegroup{Name: "fg_cold", Files: []mssqlstorage.File{{Name: "fg_cold_1", Path: "/data/fg_cold_1.ndf"}}}
	coldHeld := mssqlstorage.ObservedFilegroup{Name: "fg_cold", Files: []mssqlstorage.File{{Name: "fg_cold_1", Path: "/data/fg_cold_1.ndf"}}}

	result, err := mssqlstorage.CompareService{}.CompareObjects(context.Background(),
		comparison(must.Must(schemaext.NewObjects(mssqlstorage.DeclaredFilegroup(cold))), observed(&hotHeld, &coldHeld)))

	c.Assert(err, qt.IsNil)
	c.Assert(result.Unmanaged, qt.HasLen, 0)
	c.Assert(result.Counts, qt.DeepEquals, []schemaext.ObjectCount{{Kind: mssqlstorage.ChangeKind, Matched: 1, Removed: 1}})
	statements, _, err := plan(c, result.Changes)
	c.Assert(err, qt.IsNil)
	c.Assert(statements, qt.DeepEquals, []string{
		"ALTER DATABASE CURRENT REMOVE FILE [fg_hot_1];",
		"ALTER DATABASE CURRENT REMOVE FILEGROUP [fg_hot];",
	})
}

// A filegroup, a function and a scheme an administrator made, in a schema
// that declares nothing of their kinds, plan nothing: each is adopted into
// the declaration and reported as unmanaged.
func TestCompareObjects_UndeclaredKindsAreUnmanaged(t *testing.T) {
	c := qt.New(t)

	result, err := mssqlstorage.CompareService{}.CompareObjects(context.Background(), comparison(schemaext.Objects{}, observed(&hotHeld, &ordersAt, &held)))

	c.Assert(err, qt.IsNil)
	c.Assert(result.Changes, qt.HasLen, 0)
	c.Assert(result.Desired.Objects.Len(), qt.Equals, 3)
	c.Assert(result.Unmanaged, qt.DeepEquals, []schemaext.UnmanagedObject{
		{
			Subject: mssqlstorage.Ref(mssqlstorage.FilegroupKind, "fg_hot"), Label: "SQL Server filegroup",
			Reason: "the schema declares no filegroup, so it manages none and nothing is planned for this one",
		},
		{
			Subject: mssqlstorage.Ref(mssqlstorage.FunctionKind, "pf_orders"), Label: "SQL Server partition function",
			Reason: "the schema declares no partition function, so it manages none and nothing is planned for this one",
		},
		{
			Subject: mssqlstorage.Ref(mssqlstorage.SchemeKind, "ps_orders"), Label: "SQL Server partition scheme",
			Reason: "the schema declares no partition scheme, so it manages none and nothing is planned for this one",
		},
	})
}

// A source that cannot declare storage objects adopts the ones the database
// holds rather than dropping them.
func TestCompareObjects_Adopts(t *testing.T) {
	c := qt.New(t)
	request := comparison(schemaext.Objects{}, observed(&ordersAt))
	request.Desired.Coverage = schemaext.Coverage{}
	result, err := mssqlstorage.CompareService{}.CompareObjects(context.Background(), request)
	c.Assert(err, qt.IsNil)
	c.Assert(result.Changes, qt.HasLen, 0)
	c.Assert(result.Desired.Objects.Len(), qt.Equals, 1)
}

func TestPlan_FailurePath(t *testing.T) {
	for _, test := range []struct {
		name    string
		desired schemaext.Value
		current schemaext.Value
		want    string
	}{
		{
			name:    "new boundaries",
			desired: &mssqlstorage.DesiredFunction{Name: "pf_orders", Input: "int", Range: "RIGHT", Values: []string{"100", "300"}},
			current: &ordersAt,
			want:    `.*partition function "pf_orders" changes its input type, range or boundaries.*SPLIT RANGE or MERGE RANGE.*`,
		},
		{
			name:    "another filegroup mapping",
			desired: &mssqlstorage.DesiredScheme{Name: "ps_orders", Function: "pf_orders", Filegroups: []string{"PRIMARY"}},
			current: &held,
			want:    `.*partition scheme "ps_orders" changes its function or filegroups.*`,
		},
		{
			name:    "a moved file",
			desired: &mssqlstorage.DesiredFilegroup{Name: "fg_hot", Files: []mssqlstorage.File{{Name: "fg_hot_1", Path: "/elsewhere/f.ndf"}}},
			current: &hotHeld,
			want:    `.*file "fg_hot_1" of filegroup "fg_hot" is at "/var/opt/mssql/data/app_fg_hot_1.ndf" on the server and declared at "/elsewhere/f.ndf".*`,
		},
	} {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			desired := must.Must(schemaext.NewObjects(schemaext.Object{Ref: must.Must(mssqlstorage.ObservedObject(test.current)).Ref, Value: test.desired, Targets: []string{platform.SQLServer}}))
			result, err := mssqlstorage.CompareService{}.CompareObjects(context.Background(), comparison(desired, observed(test.current)))
			c.Assert(err, qt.IsNil)
			c.Assert(result.Changes, qt.HasLen, 1)
			statements, _, err := plan(c, result.Changes)
			c.Assert(err, qt.ErrorIs, ptaherr.ErrUnsupportedFeature)
			c.Assert(err, qt.ErrorMatches, test.want)
			c.Assert(statements, qt.IsNil)
		})
	}
}

func TestCompareObjects_FailurePath(t *testing.T) {
	for _, test := range []struct {
		name    string
		desired []schemaext.Object
		want    string
	}{
		{
			name: "a filegroup count that does not fit the function",
			desired: []schemaext.Object{mssqlstorage.DeclaredFunction(orders),
				mssqlstorage.DeclaredScheme(mssqlstorage.DesiredScheme{Name: "ps", Function: "pf_orders", Filegroups: []string{"fg_hot", "PRIMARY"}})},
			want: `.*partition scheme "ps" maps 2 filegroups and partition function "pf_orders" has 3 partitions.*`,
		},
		{
			name:    "a function nobody holds",
			desired: []schemaext.Object{mssqlstorage.DeclaredScheme(mssqlstorage.DesiredScheme{Name: "ps", Function: "pf_none", Filegroups: []string{"fg_hot", "PRIMARY"}})},
			want:    `.*partition scheme "ps" names partition function "pf_none", which is neither declared nor in the database`,
		},
		{
			name:    "two filegroups the server reads as one",
			desired: []schemaext.Object{mssqlstorage.DeclaredFilegroup(mssqlstorage.DesiredFilegroup{Name: "fg "}), mssqlstorage.DeclaredFilegroup(mssqlstorage.DesiredFilegroup{Name: "fg"})},
			want:    `.*are one object under the database collation`,
		},
	} {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			result, err := mssqlstorage.CompareService{}.CompareObjects(context.Background(), comparison(must.Must(schemaext.NewObjects(test.desired...)), schemaext.Objects{}))
			c.Assert(err, qt.ErrorMatches, test.want)
			c.Assert(result.Changes, qt.IsNil)
		})
	}
}

// A reversed creation drops what the forward plan created.
func TestReverseChanges(t *testing.T) {
	c := qt.New(t)
	forward := []schemaext.ChangeRecord{{Subject: mssqlstorage.Ref(mssqlstorage.FunctionKind, "pf_orders"), Value: &mssqlstorage.Change{FunctionAfter: &orders}}}
	reversed, err := mssqlstorage.ReverseService{}.ReverseChanges(context.Background(), schemaext.ReversalRequest{Target: platform.SQLServer, Changes: forward})
	c.Assert(err, qt.IsNil)
	c.Assert(reversed, qt.HasLen, 1)
	statements, _, err := plan(c, []schemaext.ChangeRecord{reversed[0].Change})
	c.Assert(err, qt.IsNil)
	c.Assert(statements, qt.DeepEquals, []string{"DROP PARTITION FUNCTION [pf_orders];"})
}

// Every codec reads back what it writes.
func TestCodecs_RoundTrip(t *testing.T) {
	values := []schemaext.Payload{&hot, &hotHeld, &orders, &ordersAt, &scheme, &held,
		&mssqlstorage.Change{FilegroupBefore: &hotHeld, FilegroupAfter: &hot},
		&mssqlstorage.Operation{Action: mssqlstorage.CreateScheme, Scheme: &mssqlstorage.PartitionScheme{Name: "ps", Function: "pf", Filegroups: []string{"fg"}}},
	}
	codecs := mssqlstorage.Codecs()
	for index, value := range values {
		t.Run(string(value.Kind()), func(t *testing.T) {
			c := qt.New(t)
			data, err := codecs[index].Encode(value)
			c.Assert(err, qt.IsNil)
			decoded, err := codecs[index].Decode(data)
			c.Assert(err, qt.IsNil)
			c.Assert(decoded, qt.DeepEquals, value)
		})
	}
}

func TestReverseFileChange(t *testing.T) {
	c := qt.New(t)
	declared := mssqlstorage.DesiredFilegroup{Name: "fg_hot", Files: []mssqlstorage.File{{Name: "fg_hot_1"}, {Name: "fg_hot_2"}}}
	desired := must.Must(schemaext.NewObjects(mssqlstorage.DeclaredFilegroup(declared)))
	result, err := mssqlstorage.CompareService{}.CompareObjects(c.Context(), comparison(desired, observed(&hotHeld)))
	c.Assert(err, qt.IsNil)
	statements, _, err := plan(c, result.Changes)
	c.Assert(err, qt.IsNil)
	c.Assert(statements, qt.HasLen, 1)
	c.Assert(statements[0], qt.Contains, "ADD FILE")
	reversed, err := mssqlstorage.ReverseService{}.ReverseChanges(c.Context(), schemaext.ReversalRequest{Target: platform.SQLServer, Changes: result.Changes})
	c.Assert(err, qt.IsNil)
	c.Assert(reversed, qt.HasLen, 1)
	rollback, _, err := plan(c, []schemaext.ChangeRecord{reversed[0].Change})
	c.Assert(err, qt.IsNil)
	c.Assert(rollback, qt.DeepEquals, []string{"ALTER DATABASE CURRENT REMOVE FILE [fg_hot_2];"})
}

func TestCatalogBoundaries(t *testing.T) {
	for _, test := range []struct{ input, held, x, y string }{
		{"decimal(10)", "decimal(10,0)", "100", "100"},
		{"integer", "int", "200", "200"},
		{"dec(10,2)", "decimal(10,2)", "1.5", "1.50"},
		{"float(53)", "float", "1.23456789", "1.2345678899999999e+000"},
		{"real", "real", "1.23", "1.2300000190734863e+000"},
		{"uniqueidentifier", "uniqueidentifier", "'ef014c37-8234-4437-8044-a42cc93e4ae2'", "'EF014C37-8234-4437-8044-A42CC93E4AE2'"},
		{"datetime", "datetime", "'2023-12-31T23:59:59.999'", "'2024-01-01T00:00:00'"},
		{"char(5)", "char(5)", "'m'", "'m    '"},
	} {
		t.Run(test.input, func(t *testing.T) {
			c := qt.New(t)
			want := mssqlstorage.DesiredFunction{Name: "pf", Input: test.input, Values: []string{test.x}}
			got := mssqlstorage.ObservedFunction{Name: "pf", Input: test.held, Values: []string{test.y}}
			desired := must.Must(schemaext.NewObjects(mssqlstorage.DeclaredFunction(want)))
			result, err := mssqlstorage.CompareService{}.CompareObjects(c.Context(), comparison(desired, observed(&got)))
			c.Assert(err, qt.IsNil)
			c.Assert(result.Changes, qt.HasLen, 0)
		})
	}
}
func TestDuplicateBoundary(t *testing.T) {
	for _, test := range []struct{ input, x, y string }{{"int", "1", "1.0"}, {"date", "'20240101'", "'2024-01-01'"}} {
		t.Run(test.input, func(t *testing.T) {
			c := qt.New(t)
			err := mssqlstorage.ValidateFunction(mssqlstorage.PartitionFunction{Name: "pf", Input: test.input, Values: []string{test.x, test.y}})
			c.Assert(err, qt.ErrorMatches, ".*boundary value .* twice")
		})
	}
}

func TestUnsortedBoundaries(t *testing.T) {
	c := qt.New(t)
	want := mssqlstorage.DesiredFunction{Name: "pf", Input: "integer", Values: []string{"200", "100"}}
	got := mssqlstorage.ObservedFunction{Name: "pf", Input: "int", Values: []string{"100", "200"}}
	desired := must.Must(schemaext.NewObjects(mssqlstorage.DeclaredFunction(want)))
	result, err := mssqlstorage.CompareService{}.CompareObjects(c.Context(), comparison(desired, observed(&got)))
	c.Assert(err, qt.IsNil)
	c.Assert(result.Changes, qt.HasLen, 0)
}

func TestReverseFileRemoval(t *testing.T) {
	c := qt.New(t)
	current := mssqlstorage.ObservedFilegroup{Name: "fg_hot", Files: []mssqlstorage.File{
		{Name: "fg_hot_1", Path: "/data/fg_hot_1.ndf"},
		{Name: "fg_hot_2", Path: "/data/fg_hot_2.ndf"},
	}}
	desired := must.Must(schemaext.NewObjects(mssqlstorage.DeclaredFilegroup(hot)))
	result, err := mssqlstorage.CompareService{}.CompareObjects(t.Context(), comparison(desired, observed(&current)))
	c.Assert(err, qt.IsNil)
	statements, _, err := plan(c, result.Changes)
	c.Assert(err, qt.IsNil)
	c.Assert(statements, qt.DeepEquals, []string{"ALTER DATABASE CURRENT REMOVE FILE [fg_hot_2];"})
	reversed, err := mssqlstorage.ReverseService{}.ReverseChanges(t.Context(), schemaext.ReversalRequest{Target: platform.SQLServer, Changes: result.Changes})
	c.Assert(err, qt.IsNil)
	c.Assert(reversed, qt.HasLen, 1)
	rollback, _, err := plan(c, []schemaext.ChangeRecord{reversed[0].Change})
	c.Assert(err, qt.IsNil)
	c.Assert(rollback, qt.HasLen, 1)
	c.Assert(rollback[0], qt.Contains, "ADD FILE")
	c.Assert(rollback[0], qt.Contains, "/data/fg_hot_2.ndf")
}
