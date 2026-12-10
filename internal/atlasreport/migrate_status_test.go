package atlasreport_test

import (
	"bytes"
	"encoding/json"
	"testing"
	"testing/fstest"
	"time"

	qt "github.com/frankban/quicktest"

	"ptah.run/internal/atlasreport"
	"ptah.run/migration/migrator"
)

func TestWriteMigrateStatusFormat_CustomTemplate(t *testing.T) {
	c := qt.New(t)
	fsys := fstest.MapFS{
		"1_create_users.sql": {Data: []byte("CREATE TABLE users (id integer);")},
		"2_add_email.sql":    {Data: []byte("ALTER TABLE users ADD COLUMN email text;")},
	}
	redactionURL := "postgres://app:" + "secret" + "@db.local/app?token=" + "secret" + "&sslmode=disable"
	var out bytes.Buffer

	err := atlasreport.WriteMigrateStatusFormat(&out,
		`{{ .Status }}|{{ .Current }}|{{ .Next }}|{{ len .Available }}|{{ len .Applied }}|{{ len .Pending }}|{{ (index .Pending 0).Name }}`,
		atlasreport.MigrateStatusOptions{
			Driver: "sqlite",
			URL:    redactionURL,
			Dir:    "file://migrations?format=atlas",
			FS:     fsys,
			Status: &migrator.MigrationStatus{
				CurrentVersion:    1,
				AppliedMigrations: []int64{1},
				PendingMigrations: []int64{2},
				TotalMigrations:   2,
				HasPendingChanges: true,
			},
			AppliedRevisions: []migrator.MigrationRevision{
				{
					Version:     1,
					Description: "Create Users",
					AtlasType:   migrator.AtlasRevisionTypeApplied,
					Applied:     1,
					Total:       1,
				},
			},
		})

	c.Assert(err, qt.IsNil)
	c.Assert(out.String(), qt.Equals, "PENDING|1|2|2|1|1|2_add_email.sql")
}

func TestWriteMigrateStatusFormat_ExposesAtlasZeroValueFields(t *testing.T) {
	c := qt.New(t)
	var out bytes.Buffer

	err := atlasreport.WriteMigrateStatusFormat(&out,
		`{{ .Count }}|{{ .Total }}|{{ .Error }}|{{ .SQL }}`,
		atlasreport.MigrateStatusOptions{
			FS: fstest.MapFS{},
			Status: &migrator.MigrationStatus{
				CurrentVersion: 1,
			},
		})

	c.Assert(err, qt.IsNil)
	c.Assert(out.String(), qt.Equals, "0|0||")
}

func TestWriteMigrateStatusFormat_CurrentUsesAtlasTextualIdentityOrder(t *testing.T) {
	c := qt.New(t)
	var out bytes.Buffer

	err := atlasreport.WriteMigrateStatusFormat(&out, `{{ .Current }}`, atlasreport.MigrateStatusOptions{
		FS: fstest.MapFS{},
		Status: &migrator.MigrationStatus{
			CurrentVersion:       20,
			CurrentVersionKey:    "1",
			CurrentVersionKeySet: true,
		},
		AppliedRevisions: []migrator.MigrationRevision{
			{Version: 10, AtlasVersion: "x"},
			{Version: 20, AtlasVersion: "1"},
		},
		RevisionVersions: map[int64]string{
			10: "x",
			20: "1",
		},
	})

	c.Assert(err, qt.IsNil)
	c.Assert(out.String(), qt.Equals, "x")
}

func TestWriteMigrateStatusFormat_CurrentUsesNativeRuntimeOrder(t *testing.T) {
	c := qt.New(t)
	var out bytes.Buffer

	err := atlasreport.WriteMigrateStatusFormat(&out, `{{ .Current }}`, atlasreport.MigrateStatusOptions{
		FS: fstest.MapFS{},
		Status: &migrator.MigrationStatus{
			CurrentVersion:       10,
			CurrentVersionKey:    "10",
			CurrentVersionKeySet: true,
		},
		AppliedRevisions: []migrator.MigrationRevision{
			{Version: 9},
			{Version: 10},
		},
	})

	c.Assert(err, qt.IsNil)
	c.Assert(out.String(), qt.Equals, "10")
}

func TestWriteMigrateStatusFormat_DirtyExactIdentityNeedsPriorAppliedHistory(t *testing.T) {
	c := qt.New(t)
	dirty := migrator.MigrationRevision{Version: 10, AtlasVersion: "x", Applied: 1, Total: 2}

	var out bytes.Buffer
	err := atlasreport.WriteMigrateStatusFormat(&out, `{{ .Current }}`, atlasreport.MigrateStatusOptions{
		FS:               fstest.MapFS{},
		Status:           &migrator.MigrationStatus{DirtyRevision: &dirty},
		AppliedRevisions: []migrator.MigrationRevision{dirty},
	})
	c.Assert(err, qt.IsNil)
	c.Assert(out.String(), qt.Equals, "No migration applied yet")

	out.Reset()
	err = atlasreport.WriteMigrateStatusFormat(&out, `{{ .Current }}`, atlasreport.MigrateStatusOptions{
		FS: fstest.MapFS{},
		Status: &migrator.MigrationStatus{
			AppliedMigrations: []int64{1},
			DirtyRevision:     &dirty,
		},
		AppliedRevisions: []migrator.MigrationRevision{
			{Version: 1, AtlasVersion: "1", Applied: 1, Total: 1},
			dirty,
		},
	})
	c.Assert(err, qt.IsNil)
	c.Assert(out.String(), qt.Equals, "x")
}

func TestWriteMigrateStatusFormat_PartialFieldsUseTheDirtyRevision(t *testing.T) {
	c := qt.New(t)
	dirty := migrator.MigrationRevision{
		Version:        0,
		AtlasVersion:   "retired",
		Applied:        1,
		Total:          2,
		Error:          "boom\ndetail",
		ErrorStatement: "CREATE TABLE broken (\n  id integer\n);",
	}
	var out bytes.Buffer

	err := atlasreport.WriteMigrateStatusFormat(&out,
		`{{ .Count }}|{{ .Total }}|{{ .Error }}|{{ .SQL }}`,
		atlasreport.MigrateStatusOptions{
			FS:     fstest.MapFS{},
			Status: &migrator.MigrationStatus{DirtyRevision: &dirty},
			AppliedRevisions: []migrator.MigrationRevision{
				dirty,
				{Version: 1, AtlasVersion: "1", Applied: 1, Total: 1},
			},
		})

	c.Assert(err, qt.IsNil)
	c.Assert(out.String(), qt.Equals, "1|2|boom detail|CREATE TABLE broken (   id integer );")
}

func TestWriteMigrateStatusFormat_RedactsSensitiveURL(t *testing.T) {
	c := qt.New(t)
	redactionURL := "postgres://app:" + "secret" + "@db.local/app?token=" + "secret" +
		"&access_token=" + "secret" +
		"&auth-token=" + "secret" +
		"&api_key=" + "secret" +
		"&client_secret=" + "secret" +
		"&sslmode=disable"
	var out bytes.Buffer

	err := atlasreport.WriteMigrateStatusFormat(&out, `{{ .Env.URL }}`, atlasreport.MigrateStatusOptions{
		URL: redactionURL,
		FS:  fstest.MapFS{},
		Status: &migrator.MigrationStatus{
			CurrentVersion: 1,
		},
	})

	c.Assert(err, qt.IsNil)
	c.Assert(out.String(), qt.Equals, "postgres://app@db.local/app?access_token=xxxxx&api_key=xxxxx&auth-token=xxxxx&client_secret=xxxxx&sslmode=disable&token=xxxxx")
}

// A part of the URL that repeats the password is taken out after the URL is
// parsed, so the Atlas-shaped URL keeps its parts: a port that repeats the
// password does not drop the URL, and a user that repeats it needs no escape.
func TestWriteMigrateStatusFormat_KeepsTheShapeOfAURLThatRepeatsThePassword(t *testing.T) {
	tests := []struct {
		name string
		url  string
		want string
	}{
		{ // #nosec G101 -- a made-up address, not a credential
			name: "as the port",
			url:  "postgres://app:46741@127.0.0.1:46741/db",
			want: "postgres://app@127.0.0.1:xxxxx/db|127.0.0.1:xxxxx|/db",
		},
		{ // #nosec G101 -- a made-up address, not a credential
			name: "as the user and the database",
			url:  "postgres://hunter22:hunter22@127.0.0.1:46741/hunter22",
			want: "postgres://xxxxx@127.0.0.1:46741/xxxxx|127.0.0.1:46741|/xxxxx",
		},
		{ // #nosec G101 -- a made-up address, not a credential
			name: "as a parameter that is no secret",
			url:  "postgres://app:hunter22@127.0.0.1:46741/db?application_name=hunter22",
			want: "postgres://app@127.0.0.1:46741/db?application_name=xxxxx|127.0.0.1:46741|/db",
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			var out bytes.Buffer

			err := atlasreport.WriteMigrateStatusFormat(&out, `{{ .Env.URL }}|{{ .Env.URL.Host }}|{{ .Env.URL.Path }}`, atlasreport.MigrateStatusOptions{
				URL:    test.url,
				FS:     fstest.MapFS{},
				Status: &migrator.MigrationStatus{CurrentVersion: 1},
			})

			c.Assert(err, qt.IsNil)
			c.Assert(out.String(), qt.Equals, test.want)
		})
	}
}

// A flag whose name holds a secret word holds no secret, so the Atlas-shaped
// URL keeps its value beside a secret parameter it masks.
func TestWriteMigrateStatusFormat_KeepsAFlagNamedForAKey(t *testing.T) {
	c := qt.New(t)
	var out bytes.Buffer

	err := atlasreport.WriteMigrateStatusFormat(&out, `{{ .Env.URL }}`, atlasreport.MigrateStatusOptions{
		URL:    "sqlite://x.db?_foreign_keys=false&token=Tok3nValueX9",
		FS:     fstest.MapFS{},
		Status: &migrator.MigrationStatus{CurrentVersion: 1},
	})

	c.Assert(err, qt.IsNil)
	c.Assert(out.String(), qt.Equals, "sqlite://x.db?_foreign_keys=false&token=xxxxx")
}

// Each value of a repeated parameter is judged by its own value, so a flag
// keeps its text beside a secret of the same name in either order.
func TestWriteMigrateStatusFormat_JudgesEachValueOfARepeatedParameter(t *testing.T) {
	tests := []struct {
		name string
		url  string
		want string
	}{
		{name: "a flag before a secret", url: "sqlite://x.db?sslkey=true&sslkey=/srv/k.pem", want: "sqlite://x.db?sslkey=true&sslkey=xxxxx"},
		{name: "a secret before a flag", url: "sqlite://x.db?sslkey=/srv/k.pem&sslkey=true", want: "sqlite://x.db?sslkey=xxxxx&sslkey=true"},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			var out bytes.Buffer

			err := atlasreport.WriteMigrateStatusFormat(&out, `{{ .Env.URL }}`, atlasreport.MigrateStatusOptions{
				URL:    test.url,
				FS:     fstest.MapFS{},
				Status: &migrator.MigrationStatus{CurrentVersion: 1},
			})

			c.Assert(err, qt.IsNil)
			c.Assert(out.String(), qt.Equals, test.want)
		})
	}
}

func TestWriteMigrateStatusFormat_JSONShape(t *testing.T) {
	c := qt.New(t)
	fsys := fstest.MapFS{
		"1_create_users.sql": {Data: []byte("CREATE TABLE users (id integer);")},
		"2_add_email.sql":    {Data: []byte("ALTER TABLE users ADD COLUMN email text;")},
	}
	var out bytes.Buffer

	err := atlasreport.WriteMigrateStatusFormat(&out, `{{ json . }}`, atlasreport.MigrateStatusOptions{
		Driver: "sqlite",
		URL:    "sqlite://user:secret@db.sqlite?password=pw-H1dd3n&token=s3cr3t-T0ken",
		Dir:    "file://migrations?format=atlas",
		FS:     fsys,
		Status: &migrator.MigrationStatus{
			CurrentVersion:    1,
			AppliedMigrations: []int64{1},
			PendingMigrations: []int64{2},
			TotalMigrations:   2,
			HasPendingChanges: true,
		},
		AppliedRevisions: []migrator.MigrationRevision{
			{
				Version:         1,
				Description:     "create_users",
				AtlasType:       migrator.AtlasRevisionTypeApplied,
				Applied:         1,
				Total:           1,
				AppliedAt:       time.Unix(100, 0).UTC(),
				ExecutionTime:   50 * time.Millisecond,
				OperatorVersion: "Ptah",
			},
		},
	})

	c.Assert(err, qt.IsNil)
	var got migrateStatusJSONReport
	c.Assert(json.Unmarshal(out.Bytes(), &got), qt.IsNil)
	c.Assert(got.Env.Driver, qt.Equals, "sqlite")
	c.Assert(got.Env.URL.Scheme, qt.Equals, "sqlite")
	c.Assert(got.Env.URL.Host, qt.Equals, "db.sqlite")
	c.Assert(got.Env.URL.RawQuery, qt.Equals, "password=xxxxx&token=xxxxx")
	c.Assert(got.Env.URL.Schema, qt.Equals, "main")
	c.Assert(got.Env.Dir, qt.Equals, "file://migrations?format=atlas")
	c.Assert(got.Available, qt.DeepEquals, []migrateStatusJSONFile{
		{Name: "1_create_users.sql", Version: "1", Description: "create_users"},
		{Name: "2_add_email.sql", Version: "2", Description: "add_email"},
	})
	c.Assert(got.Applied, qt.DeepEquals, []migrateStatusJSONRevision{
		{
			Version:         "1",
			Description:     "create_users",
			Type:            "applied",
			Applied:         1,
			Total:           1,
			ExecutedAt:      time.Unix(100, 0).UTC(),
			ExecutionTime:   50 * time.Millisecond,
			OperatorVersion: "Ptah",
		},
	})
	c.Assert(got.Pending, qt.DeepEquals, []migrateStatusJSONFile{
		{Name: "2_add_email.sql", Version: "2", Description: "add_email"},
	})
	c.Assert(got.Current, qt.Equals, "1")
	c.Assert(got.Next, qt.Equals, "2")
	c.Assert(got.Status, qt.Equals, "PENDING")
}

// statusRevision is a revision row as the Atlas revision table holds it.
func statusRevision(c *qt.C, version int64, token, description string) migrator.MigrationRevision {
	c.Helper()
	var revision migrator.MigrationRevision
	row, err := json.Marshal(map[string]any{
		"version": version, "atlas_version": token, "description": description, "applied": 1, "total": 1,
	})
	c.Assert(err, qt.IsNil)
	c.Assert(json.Unmarshal(row, &revision), qt.IsNil)
	return revision
}

// TestWriteMigrateStatusFormat_ListsInTheCommunityBinaryOrder holds the lists
// to the order the pinned community binary prints after applying
// 10_b.sql and then 1_a.sql: Available and Pending by file name, byte for
// byte, so R__view.sql is last, and Applied by version string, not in the
// order the rows were written.
func TestWriteMigrateStatusFormat_ListsInTheCommunityBinaryOrder(t *testing.T) {
	c := qt.New(t)
	var out bytes.Buffer

	err := atlasreport.WriteMigrateStatusFormat(&out,
		`{{ range .Available }}{{ .Name }} {{ end }}|{{ range .Pending }}{{ .Version }} {{ end }}|{{ range .Applied }}{{ .Version }} {{ end }}`,
		atlasreport.MigrateStatusOptions{
			FS: fstest.MapFS{
				"1_a.sql":               {Data: []byte("CREATE TABLE a (id int);")},
				"10_b.sql":              {Data: []byte("CREATE TABLE b (id int);")},
				"2_c.sql":               {Data: []byte("CREATE TABLE c (id int);")},
				"R__view.sql":           {Data: []byte("CREATE TABLE r (id int);")},
				"20260101000000_ts.sql": {Data: []byte("CREATE TABLE ts (id int);")},
			},
			Status: &migrator.MigrationStatus{
				AppliedMigrations:    []int64{10, 1},
				PendingMigrations:    []int64{20260101000000, 2, 0},
				PendingMigrationKeys: []string{"20260101000000", "2", "R"},
				HasPendingChanges:    true,
			},
			AppliedRevisions: []migrator.MigrationRevision{
				statusRevision(c, 10, "10", "b"),
				statusRevision(c, 1, "1", "a"),
			},
		},
	)

	c.Assert(err, qt.IsNil)
	c.Assert(out.String(), qt.Equals, "10_b.sql 1_a.sql 20260101000000_ts.sql 2_c.sql R__view.sql |20260101000000 2 R |1 10 ")
}

// TestWriteMigrateStatusFormat_AppliedDescriptionIsTheRevisionRows holds
// Applied to the description the revision table holds, present when empty.
// Measured on the pinned community binary v1.3.0: a row whose description was
// rewritten to zzz under 1_init.sql reads back zzz, and the row of 1.sql
// prints "Description":"".
func TestWriteMigrateStatusFormat_AppliedDescriptionIsTheRevisionRows(t *testing.T) {
	c := qt.New(t)
	var out bytes.Buffer

	err := atlasreport.WriteMigrateStatusFormat(&out, `{{ json .Applied }}`, atlasreport.MigrateStatusOptions{
		FS: fstest.MapFS{
			"1_init.sql": {Data: []byte("CREATE TABLE a (id int);")},
			"2.sql":      {Data: []byte("CREATE TABLE b (id int);")},
		},
		Status: &migrator.MigrationStatus{AppliedMigrations: []int64{1, 2}},
		AppliedRevisions: []migrator.MigrationRevision{
			statusRevision(c, 1, "1", "zzz"),
			statusRevision(c, 2, "2", ""),
		},
	})

	c.Assert(err, qt.IsNil)
	var got []struct{ Description *string }
	c.Assert(json.Unmarshal(out.Bytes(), &got), qt.IsNil)
	c.Assert(got, qt.HasLen, 2)
	c.Assert(got[0].Description, qt.DeepEquals, new("zzz"))
	c.Assert(got[1].Description, qt.DeepEquals, new(""))
}

func TestWriteMigrateStatusFormat_JSONPreservesPresentEmptyIdentities(t *testing.T) {
	c := qt.New(t)
	var revision migrator.MigrationRevision
	c.Assert(json.Unmarshal([]byte(`{"version":1,"atlas_version":"","applied":1,"total":1}`), &revision), qt.IsNil)
	var out bytes.Buffer

	err := atlasreport.WriteMigrateStatusFormat(&out, `{{ json . }}`, atlasreport.MigrateStatusOptions{
		FS: fstest.MapFS{
			"1_only.sql": {Data: []byte("CREATE TABLE only (id integer);")},
		},
		Status: &migrator.MigrationStatus{
			CurrentVersion:       1,
			CurrentVersionKey:    "",
			CurrentVersionKeySet: true,
			AppliedMigrations:    []int64{1},
		},
		AppliedRevisions: []migrator.MigrationRevision{revision},
		RevisionVersions: map[int64]string{1: ""},
	})

	c.Assert(err, qt.IsNil)
	var got struct {
		Current   *string
		Available []struct{ Version *string }
		Applied   []struct{ Version *string }
	}
	c.Assert(json.Unmarshal(out.Bytes(), &got), qt.IsNil)
	c.Assert(got.Current, qt.IsNotNil)
	c.Assert(*got.Current, qt.Equals, "")
	c.Assert(got.Available, qt.HasLen, 1)
	c.Assert(got.Available[0].Version, qt.IsNotNil)
	c.Assert(*got.Available[0].Version, qt.Equals, "")
	c.Assert(got.Applied, qt.HasLen, 1)
	c.Assert(got.Applied[0].Version, qt.IsNotNil)
	c.Assert(*got.Applied[0].Version, qt.Equals, "")
}

func TestWriteMigrateStatusFormat_JSONNamesNoMigrationState(t *testing.T) {
	c := qt.New(t)
	var out bytes.Buffer

	err := atlasreport.WriteMigrateStatusFormat(&out, `{{ json . }}`, atlasreport.MigrateStatusOptions{
		FS:     fstest.MapFS{},
		Status: &migrator.MigrationStatus{},
	})

	c.Assert(err, qt.IsNil)
	var got struct{ Current string }
	c.Assert(json.Unmarshal(out.Bytes(), &got), qt.IsNil)
	c.Assert(got.Current, qt.Equals, "No migration applied yet")
}

func TestWriteMigrateStatusFormat_OmitsDescriptionForVersionOnlyFile(t *testing.T) {
	c := qt.New(t)
	fsys := fstest.MapFS{
		"1.sql": {Data: []byte("CREATE TABLE users (id integer);")},
	}
	var out bytes.Buffer

	err := atlasreport.WriteMigrateStatusFormat(&out, `{{ json . }}`, atlasreport.MigrateStatusOptions{
		FS: fsys,
		Status: &migrator.MigrationStatus{
			PendingMigrations: []int64{1},
			TotalMigrations:   1,
			HasPendingChanges: true,
		},
	})

	c.Assert(err, qt.IsNil)
	var got migrateStatusJSONReport
	c.Assert(json.Unmarshal(out.Bytes(), &got), qt.IsNil)
	c.Assert(got.Available, qt.DeepEquals, []migrateStatusJSONFile{
		{Name: "1.sql", Version: "1"},
	})
	c.Assert(got.Pending, qt.DeepEquals, []migrateStatusJSONFile{
		{Name: "1.sql", Version: "1"},
	})
}

func TestWriteMigrateStatusFormat_RejectsInvalidTemplate(t *testing.T) {
	c := qt.New(t)
	var out bytes.Buffer

	err := atlasreport.WriteMigrateStatusFormat(&out, `{{ if }}`, atlasreport.MigrateStatusOptions{
		FS: fstest.MapFS{},
		Status: &migrator.MigrationStatus{
			CurrentVersion: 1,
		},
	})

	c.Assert(err, qt.ErrorMatches, `parse format: .*`)
	c.Assert(out.String(), qt.Equals, "")
}

type migrateStatusJSONReport struct {
	Env struct {
		Driver string
		URL    atlasReportJSONURL
		Dir    string
	}
	Available []migrateStatusJSONFile
	Applied   []migrateStatusJSONRevision
	Pending   []migrateStatusJSONFile
	Current   string
	Next      string
	Status    string
}

type migrateStatusJSONRevision struct {
	Version         string
	Description     string
	Type            string
	Applied         int
	Total           int
	ExecutedAt      time.Time
	ExecutionTime   time.Duration
	Error           string
	ErrorStmt       string
	OperatorVersion string
}

type migrateStatusJSONFile struct {
	Name        string
	Version     string
	Description string
	Type        string
}
