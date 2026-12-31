package dbtest_test

import (
	"context"
	"os"
	"path/filepath"
	"testing"

	qt "github.com/frankban/quicktest"
	"github.com/go-extras/go-kit/must"

	"ptah.run/engine/builtin"
	"ptah.run/migration/dbtest"
)

// datasetCase loads the manifest at path and then runs one statement.
func datasetCase(path string) dbtest.Case {
	return dbtest.Case{Name: "shop", Steps: []dbtest.Step{
		{Name: "load", Dataset: &dbtest.DatasetStep{Manifest: path}},
		{Exec: "SELECT 1"},
	}}
}

// writeManifest writes a manifest and its files into a directory of their own.
func writeManifest(c *qt.C, manifest string, files map[string]string) string {
	dir := c.TempDir()
	for name, body := range files {
		c.Assert(os.WriteFile(filepath.Join(dir, name), []byte(body), 0o600), qt.IsNil)
	}
	path := filepath.Join(dir, "shop.yaml")
	c.Assert(os.WriteFile(path, []byte(manifest), 0o600), qt.IsNil)
	return path
}

// TestRunMigrationTest_Dataset_FailurePath pins the refusals a run with a
// dataset step answers before it reaches a database. The PostgreSQL rows name
// a server nothing listens on, so a refusal that came after a connection
// would fail with a connection error instead.
func TestRunMigrationTest_Dataset_FailurePath(t *testing.T) {
	tests := []struct {
		name     string
		dbURL    string
		manifest string
		files    map[string]string
		wantErr  string
	}{
		{
			name:     "the ephemeral SQLite default",
			manifest: "tables:\n  - {table: t, csv: t.csv}\n",
			files:    map[string]string{"t.csv": "id\n1\n"},
			wantErr: `cannot load the dataset: a dataset step reads keys and types from a PostgreSQL catalog, ` +
				`and the default ephemeral test database is SQLite`,
		},
		{
			name:     "a MySQL URL",
			dbURL:    "mysql://root@localhost:1/db",
			manifest: "tables:\n  - {table: t, csv: t.csv}\n",
			files:    map[string]string{"t.csv": "id\n1\n"},
			wantErr:  `cannot load the dataset: a dataset step loads into PostgreSQL only, and the test database is mysql`,
		},
		{
			name:     "a file over its row limit",
			dbURL:    "postgres://nobody@127.0.0.1:1/db",
			manifest: "limits: {max_rows: 1}\ntables:\n  - {table: t, csv: t.csv}\n",
			files:    map[string]string{"t.csv": "id\n1\n2\n"},
			wantErr:  `cannot load the dataset: test case "shop", step 1: .*shop.yaml: table t: csv t.csv has more than the limit of 1 rows`,
		},
		{
			name:     "a salt that is not set",
			dbURL:    "postgres://nobody@127.0.0.1:1/db",
			manifest: "tables:\n  - {table: t, csv: t.csv, masks: [{columns: [id], method: HASH, salt_env: PTAH_DBTEST_UNSET_SALT}]}\n",
			files:    map[string]string{"t.csv": "id\n1\n"},
			wantErr:  `cannot load the dataset: test case "shop", step 1: .*shop.yaml: table t: salt_env PTAH_DBTEST_UNSET_SALT is not set`,
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			path := writeManifest(c, test.manifest, test.files)

			report, err := dbtest.RunMigrationTest(context.Background(), dbtest.Options{
				Runtime: must.Must(builtin.New()),
				DBURL:   test.dbURL,
				Cases:   []dbtest.Case{datasetCase(path)},
			})

			c.Assert(err, qt.ErrorIs, dbtest.ErrDatasetRefused)
			c.Assert(err, qt.ErrorMatches, test.wantErr)
			c.Assert(report, qt.IsNil)
		})
	}
}

// TestRunSchemaTest_Dataset_FailurePath is the schema-test entry point of the
// same refusal.
func TestRunSchemaTest_Dataset_FailurePath(t *testing.T) {
	c := qt.New(t)
	path := writeManifest(c, "tables:\n  - {table: t, csv: t.csv}\n", map[string]string{"t.csv": "id\n1\n"})

	report, err := dbtest.RunSchemaTest(context.Background(), dbtest.SchemaOptions{
		Runtime: must.Must(builtin.New()),
		Cases:   []dbtest.Case{datasetCase(path)},
	})

	c.Assert(err, qt.ErrorIs, dbtest.ErrDatasetRefused)
	c.Assert(err, qt.ErrorMatches, `cannot load the dataset: a dataset step reads keys and types from a PostgreSQL catalog, .*`)
	c.Assert(report, qt.IsNil)
}

// TestRunMigrationTest_ASkippedDatasetCaseReadsNothing skips the only case
// with a dataset step, so the run neither reads the manifest nor refuses
// SQLite for it.
func TestRunMigrationTest_ASkippedDatasetCaseReadsNothing(t *testing.T) {
	c := qt.New(t)
	skipped := datasetCase(filepath.Join(c.TempDir(), "absent.yaml"))
	skipped.Skip = true

	report, err := dbtest.RunMigrationTest(context.Background(), dbtest.Options{
		Runtime: must.Must(builtin.New()),
		Cases:   []dbtest.Case{skipped},
	})

	c.Assert(err, qt.IsNil)
	c.Assert(report.Cases[0].Skipped, qt.IsTrue)
}

func TestParseCases_DatasetStep_HappyPath(t *testing.T) {
	c := qt.New(t)

	cases, err := dbtest.ParseCases([]byte("cases:\n  - name: load\n    steps:\n      - dataset:\n          manifest: datasets/shop.yaml\n"))

	c.Assert(err, qt.IsNil)
	c.Assert(cases[0].Steps[0].Dataset, qt.DeepEquals, &dbtest.DatasetStep{Manifest: "datasets/shop.yaml"})
}

func TestParseCases_DatasetStep_FailurePath(t *testing.T) {
	tests := []struct {
		name    string
		yaml    string
		wantErr string
	}{
		{
			name:    "no manifest",
			yaml:    "cases:\n  - name: load\n    steps:\n      - dataset: {}\n",
			wantErr: `case 1: test case "load", step 1: dataset requires a manifest or snapshot`,
		},
		{
			name:    "a second action",
			yaml:    "cases:\n  - name: load\n    steps:\n      - {dataset: {manifest: m.yaml}, exec: SELECT 1}\n",
			wantErr: `case 1: test case "load", step 1: step must set exactly one of .*, but 2 are set`,
		},
		{
			name:    "an unknown key",
			yaml:    "cases:\n  - name: load\n    steps:\n      - dataset: {manifest: m.yaml, seed: 3}\n",
			wantErr: `(?s)parse test cases: .*field seed not found in type dbtest.DatasetStep`,
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)

			cases, err := dbtest.ParseCases([]byte(test.yaml))

			c.Assert(err, qt.ErrorMatches, test.wantErr)
			c.Assert(cases, qt.IsNil)
		})
	}
}

// datasetReport is a profiled case whose preparation loaded a dataset.
func datasetReport() *dbtest.Report {
	return &dbtest.Report{Cases: []dbtest.CaseResult{{
		Name: "shop", Passed: true,
		Profile: &dbtest.CaseProfile{
			Preparation: dbtest.ProfilePreparation{
				Steps: []dbtest.PreparationStep{{
					Index: 1, Name: "load", Kind: "dataset", Passed: true,
					Dataset: &dbtest.DatasetRecord{
						Manifest: "datasets/shop.yaml", SHA256: "78bd9b957872f9f5aaaabbbbccccdddd", Seed: 7,
						Tables: []dbtest.DatasetTable{
							{
								Table: "public.customers", Source: "csv", File: "customers.csv", FileSHA256: "0114f4831b293bf8eeee",
								RowsRead: 200, RowsLoaded: 50, Sample: "rows 50",
								Masks: []dbtest.DatasetMask{
									{Columns: []string{"email"}, Method: "HASH"},
									{Columns: []string{"phone"}, Method: "PARTIAL", KeepRight: 2},
								},
							},
							{Table: "public.orders", Source: "csv", File: "orders.csv", FileSHA256: "684d063faa6110e8ffff",
								RowsRead: 1000, RowsWithoutParent: 748, RowsLoaded: 252},
							{Table: "public.events", Source: "generate", RowsRead: 300, RowsLoaded: 300},
							{Table: "public.audit", Source: "generate", RowsRead: 40, RowsLoaded: 30, RowsNotStored: 10},
						},
					},
				}},
				Tables: make([]dbtest.TableFingerprint, 0), TablesState: dbtest.MetricMeasured,
			},
			Steps: make([]dbtest.StepProfile, 0),
		},
	}}}
}

// TestReport_DatasetRecord_HappyPath reads the dataset identity in every
// format: the manifest digest, the seed and the rows per table.
func TestReport_DatasetRecord_HappyPath(t *testing.T) {
	tests := []struct {
		format string
		want   []string
	}{
		{format: "text", want: []string{
			"        step 1 \"load\" dataset\n          manifest datasets/shop.yaml sha256:78bd9b957872f9f5, seed 7\n",
			"          public.customers from csv customers.csv sha256:0114f4831b293bf8: 200 read, sample rows 50, 50 loaded, " +
				"HASH(email), PARTIAL(phone) keeping 2\n",
			"          public.orders from csv orders.csv sha256:684d063faa6110e8: 1000 read, 748 without a kept parent, 252 loaded\n",
			"          public.events from generate: 300 read, 300 loaded\n",
			"          public.audit from generate: 40 read, 30 loaded, 10 not stored\n",
		}},
		{format: "json", want: []string{
			`"manifest": "datasets/shop.yaml"`,
			`"seed": 7`,
			`"rows_without_parent": 748`,
			`"rows_loaded": 252`,
			`"rows_not_stored": 10`,
			`"keep_right": 2`,
		}},
		{format: "html", want: []string{
			"<td>manifest datasets/shop.yaml</td><td>sha256:78bd9b957872f9f5, seed 7</td>",
			`<td colspan="3">public.events from generate: 300 read, 300 loaded</td>`,
			`<td colspan="3">public.audit from generate: 40 read, 30 loaded, 10 not stored</td>`,
		}},
	}
	for _, test := range tests {
		t.Run(test.format, func(t *testing.T) {
			c := qt.New(t)

			rendered, err := datasetReport().Render(test.format)

			c.Assert(err, qt.IsNil)
			for _, want := range test.want {
				c.Assert(rendered, qt.Contains, want)
			}
		})
	}
}
