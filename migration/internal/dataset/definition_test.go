package dataset_test

import (
	"database/sql"
	"math"
	"math/big"
	"os"
	"path/filepath"
	"strconv"
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/migration/internal/dataset"
)

// loadDefinition loads a definition through the fake engine.
func loadDefinition(c *qt.C, definition *dataset.Definition, shapes map[string]dataset.Table) (*fakeEngine, dataset.Record, error) {
	c.Helper()
	pin, err := definition.Pin()
	if err != nil {
		return nil, dataset.Record{}, err
	}
	opened, err := dataset.ReopenSource(c.Context(), pin)
	c.Assert(err, qt.IsNil)
	engine := newFakeEngine()
	planned, err := opened.Plan(c.Context(), nil, engine, shapes)
	if err != nil {
		return engine, dataset.Record{}, err
	}
	record, err := planned.Load(c.Context(), nil, engine)
	return engine, record, err
}

// number is the value of a number in an HCL file: a decimal at 512 bits.
func number(c *qt.C, text string) *big.Float {
	c.Helper()
	value, _, err := big.ParseFloat(text, 10, 512, big.ToNearestEven)
	c.Assert(err, qt.IsNil)
	return value
}

// A number keeps its digits, far beyond the ones a float64 holds.
func TestFormatNumber(t *testing.T) {
	free := dataset.Column{Kind: dataset.KindNumeric}
	single, double := dataset.Column{Kind: dataset.KindNumeric, Float32: true}, dataset.Column{Kind: dataset.KindNumeric, Float64: true}
	scaled := func(precision, scale int) dataset.Column {
		return dataset.Column{Kind: dataset.KindNumeric, Bounded: true, Precision: precision, Scale: scale}
	}
	tests := []struct {
		name, number string
		column       dataset.Column
		want         string
	}{
		{"zero", "0", free, "0"},
		{"an integer of 30 digits", "123456789012345678901234567890", free, "123456789012345678901234567890"},
		{"the first integer a float64 does not hold", "9007199254740993", scaled(30, 0), "9007199254740993"},
		{"a negative integer", "-9007199254740993", scaled(30, 2), "-9007199254740993.00"},
		{"a power of two", "1152921504606846976", free, "1152921504606846976"},
		{"a decimal", "0.1", free, "0.1"},
		{"a decimal of 30 digits", "-1234567890.12345678901234567891", free, "-1234567890.12345678901234567891"},
		{"a decimal of 30 digits in its scale", "1234567890.12345678901234567891", scaled(40, 20), "1234567890.12345678901234567891"},
		{"an exponent", "1.5e20", free, "150000000000000000000"},
		{"a negative exponent", "25e-7", scaled(10, 6), "0.000003"},
		{"a large exponent", "1e300", free, "1e+300"},
		{"half a unit", "0.125", scaled(6, 2), "0.13"},
		{"half a unit that no binary number holds", "1.005", scaled(6, 2), "1.01"},
		{"half a unit below zero", "-1.005", scaled(6, 2), "-1.01"},
		{"less than half a unit", "1.00499999999999999999", scaled(6, 2), "1.00"},
		{"a scale before the decimal point", "-12350", scaled(3, -2), "-12400"},
		{"a real column", "0.1234567891234", single, "0.12345679"},
		{"a double column", "0.1234567890123456789", double, "0.12345678901234568"},
		{"an integer a double does not hold", "9007199254740993", double, "9.007199254740992e+15"},
		{"a number above real", "1e40", single, "10000000000000000000000000000000000000000"},
		{"a number below real", "-1e-50", single, "-1e-50"},
		{"the smallest real", "1e-45", single, "1e-45"},
		{"a number above double", "1e400", double, "1e+400"},
		{"zero in a double column", "0", double, "0"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			c := qt.New(t)
			c.Assert(dataset.FormatNumber(number(c, tt.number), tt.column), qt.Equals, tt.want)
		})
	}
}

// A third has no end as a decimal, and a double column stores the nearest number of
// its type, as it does for the same expression in SQL.
func TestFormatNumber_OfAComputedDouble(t *testing.T) {
	c := qt.New(t)
	third := new(big.Float).Quo(number(c, "1"), number(c, "3"))

	c.Assert(dataset.FormatNumber(third, dataset.Column{Kind: dataset.KindNumeric, Float64: true}), qt.Equals, "0.3333333333333333")
	c.Assert(dataset.FormatNumber(third, dataset.Column{Kind: dataset.KindNumeric, Float32: true}), qt.Equals, "0.33333334")
}

// A computed number ends where its decimal does, and a drawn one reads as the
// float64 it is.
func TestFormatNumber_OfAComputedNumber(t *testing.T) {
	c := qt.New(t)
	free := dataset.Column{Kind: dataset.KindNumeric}
	product := new(big.Float).Mul(number(c, "0.1"), number(c, "3"))

	c.Assert(dataset.FormatNumber(product, free), qt.Equals, "0.3")
	c.Assert(dataset.FormatNumber(big.NewFloat(0.1), free), qt.Equals, "0.1")
	c.Assert(dataset.FormatNumber(big.NewFloat(1<<60), free), qt.Equals, "1152921504606846976")
	c.Assert(dataset.FormatNumber(big.NewFloat(math.Inf(-1)), free), qt.Equals, "-Inf")
	c.Assert(dataset.FormatNumber(new(big.Float).SetInt64(math.MaxInt64), free), qt.Equals, "9223372036854775807")
}

// storeShapes is a small schema with a shape for each way a column gets its
// value: a key, a reference, a default, an enum, and a type with no generator.
func storeShapes() map[string]dataset.Table {
	return map[string]dataset.Table{
		"tenants": {
			Name: "public.tenants",
			Columns: []dataset.Column{
				{Name: "id", Type: "integer", Kind: dataset.KindInteger, NotNull: true},
				{Name: "slug", Type: "character varying(8)", Kind: dataset.KindText, MaxLength: 8, NotNull: true},
				{Name: "tier", Type: "tier", Kind: dataset.KindEnum, Labels: []string{"free", "paid"}, NotNull: true},
				{Name: "created_at", Type: "timestamp", Kind: dataset.KindTimestamp, NotNull: true, HasDefault: true},
				{Name: "tags", Type: "text[]"},
			},
			Keys: []dataset.Key{{Name: "tenants_pkey", Columns: []string{"id"}, Primary: true}, {Name: "tenants_slug", Columns: []string{"slug"}}},
		},
		"invoices": {
			Name: "public.invoices",
			Columns: []dataset.Column{
				{Name: "id", Type: "bigint", Kind: dataset.KindInteger, NotNull: true, HasDefault: true, UniqueDefault: true},
				{Name: "tenant_id", Type: "integer", Kind: dataset.KindInteger, NotNull: true},
				{Name: "parent_id", Type: "bigint", Kind: dataset.KindInteger},
				{Name: "amount", Type: "numeric(4,2)", Kind: dataset.KindNumeric, Bounded: true, Precision: 4, Scale: 2, NotNull: true},
				{Name: "paid", Type: "boolean", Kind: dataset.KindBoolean, NotNull: true},
				{Name: "due_on", Type: "date", Kind: dataset.KindDate, NotNull: true},
				{Name: "note", Type: "text", Kind: dataset.KindText, NotNull: true},
				{Name: "token", Type: "uuid", Kind: dataset.KindUUID, NotNull: true},
			},
			Keys: []dataset.Key{{Name: "invoices_pkey", Columns: []string{"id"}, Primary: true}},
			ForeignKeys: []dataset.ForeignKey{
				{Name: "invoices_tenant", Columns: []string{"tenant_id"}, Parent: "public.tenants", ParentColumns: []string{"id"}},
				{Name: "invoices_parent", Columns: []string{"parent_id"}, Parent: "public.invoices", ParentColumns: []string{"id"}},
			},
		},
	}
}

// constant writes the same text in every row.
func constant(text string) func() func(dataset.GeneratedRow) (sql.NullString, error) {
	return func() func(dataset.GeneratedRow) (sql.NullString, error) {
		return func(dataset.GeneratedRow) (sql.NullString, error) {
			return sql.NullString{String: text, Valid: true}, nil
		}
	}
}

// A definition names the tables and the rows. Every column it leaves out gets a
// value of its type, and the ones the server fills, or cannot be generated and
// may be NULL, are left out of the insert.
func TestDefinition_GeneratesWhatItLeavesOut(t *testing.T) {
	c := qt.New(t)

	engine, record, err := loadDefinition(c, &dataset.Definition{Name: "store", Tables: []dataset.DefinedTable{
		{Name: "invoices", Rows: 40}, {Name: "tenants", Rows: 5},
	}}, storeShapes())

	c.Assert(err, qt.IsNil)
	c.Assert(record.Tables, qt.HasLen, 2)
	c.Assert(record.Tables[0].Table, qt.Equals, "public.tenants")
	c.Assert(engine.columns["public.tenants"], qt.DeepEquals, []string{"id", "slug", "tier"})
	c.Assert(engine.column("public.tenants", "id"), qt.DeepEquals, []string{"1", "2", "3", "4", "5"})
	c.Assert(engine.column("public.tenants", "slug"), qt.DeepEquals, []string{"1", "2", "3", "4", "5"})
	for _, tier := range engine.column("public.tenants", "tier") {
		c.Assert(tier, qt.Matches, "free|paid")
	}
	c.Assert(engine.columns["public.invoices"], qt.DeepEquals, []string{"tenant_id", "amount", "paid", "due_on", "note", "token"})
	for _, tenant := range engine.column("public.invoices", "tenant_id") {
		c.Assert(tenant, qt.Matches, "[1-5]")
	}
	for _, amount := range engine.column("public.invoices", "amount") {
		c.Assert(amount, qt.Matches, `\d{1,2}\.\d{2}`)
	}
	for _, due := range engine.column("public.invoices", "due_on") {
		c.Assert(due, qt.Matches, `202\d-\d{2}-\d{2}`)
	}
	for _, note := range engine.column("public.invoices", "note") {
		c.Assert(note, qt.HasLen, 12)
	}
}

// The same seed gives the same rows, and another seed gives others.
func TestDefinition_TheSeedDecidesTheRows(t *testing.T) {
	c := qt.New(t)
	notes := func(seed int64) []string {
		engine, _, err := loadDefinition(c, &dataset.Definition{Name: "store", Seed: seed, Tables: []dataset.DefinedTable{
			{Name: "tenants", Rows: 2}, {Name: "invoices", Rows: 5},
		}}, storeShapes())
		c.Assert(err, qt.IsNil)
		return engine.column("public.invoices", "note")
	}
	c.Assert(notes(1), qt.DeepEquals, notes(1))
	c.Assert(notes(1), qt.Not(qt.DeepEquals), notes(2))
}

// An expression reads the columns beside it, whichever side they are written on.
func TestDefinition_AnExpressionReadsItsRow(t *testing.T) {
	c := qt.New(t)
	slug := dataset.DefinedColumn{Name: "slug", Reads: []string{"id"}, Writer: func() func(dataset.GeneratedRow) (sql.NullString, error) {
		return func(row dataset.GeneratedRow) (sql.NullString, error) {
			return sql.NullString{String: "t-" + row.Values["id"].Value.String + "-" + strconv.Itoa(row.Index), Valid: true}, nil
		}
	}}
	id := dataset.DefinedColumn{Name: "id", Writer: func() func(dataset.GeneratedRow) (sql.NullString, error) {
		return func(row dataset.GeneratedRow) (sql.NullString, error) {
			return sql.NullString{String: strconv.Itoa(row.Index + 100), Valid: true}, nil
		}
	}}

	engine, _, err := loadDefinition(c, &dataset.Definition{Name: "store", Tables: []dataset.DefinedTable{
		{Name: "tenants", Rows: 2, Columns: []dataset.DefinedColumn{slug, id}},
	}}, storeShapes())

	c.Assert(err, qt.IsNil)
	c.Assert(engine.column("public.tenants", "slug"), qt.DeepEquals, []string{"t-100-0", "t-101-1"})
}

func TestDefinition_Generate_FailurePath(t *testing.T) {
	reading := func(name string, reads ...string) dataset.DefinedColumn {
		return dataset.DefinedColumn{Name: name, Reads: reads, Writer: constant("1")}
	}
	tenants := func(columns ...dataset.DefinedColumn) []dataset.DefinedTable {
		return []dataset.DefinedTable{{Name: "tenants", Rows: 1, Columns: columns}}
	}
	tests := []struct {
		name   string
		tables []dataset.DefinedTable
		want   string
	}{
		{"a parent the dataset does not generate", []dataset.DefinedTable{{Name: "invoices", Rows: 1}},
			".*column tenant_id: it references public.tenants, which the dataset does not generate; add a table block for it, or set the column's value"},
		{"an unknown column", tenants(reading("nope")), ".*the table has no column nope"},
		{"a cycle", tenants(reading("id", "slug"), reading("slug", "id")), ".*column id reads itself through the columns it reads"},
		{"a column the server fills", tenants(reading("slug", "created_at")), ".*column slug reads row.created_at, and the dataset writes no such column.*"},
		{"a reference", []dataset.DefinedTable{{Name: "tenants", Rows: 1}, {Name: "invoices", Rows: 1, Columns: []dataset.DefinedColumn{reading("note", "tenant_id")}}},
			".*column note reads row.tenant_id, which is drawn from its parent table.*"},
		{"too many rows", []dataset.DefinedTable{{Name: "tenants", Rows: dataset.MaxTableRows + 1}}, ".*above the limit of 1000000 rows"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			c := qt.New(t)
			_, _, err := loadDefinition(c, &dataset.Definition{Name: "store", Tables: tt.tables}, storeShapes())
			c.Assert(err, qt.ErrorIs, dataset.ErrRefused)
			c.Assert(err, qt.ErrorMatches, tt.want)
		})
	}
}

// writeFiles writes CSV files below a new directory.
func writeFiles(c *qt.C, files map[string]string) string {
	c.Helper()
	dir := c.TempDir()
	for name, body := range files {
		path := filepath.Join(dir, filepath.FromSlash(name))
		c.Assert(os.MkdirAll(filepath.Dir(path), 0o700), qt.IsNil)
		c.Assert(os.WriteFile(path, []byte(body), 0o600), qt.IsNil)
	}
	return dir
}

// fixtures is a definition over the files of a directory.
func fixtures(dir string, include, exclude []string) *dataset.Definition {
	return &dataset.Definition{
		Name: "fixtures", Directory: dir, OpenDirectory: func() (*os.Root, error) { return os.OpenRoot(dir) },
		Include: include, Exclude: exclude,
	}
}

// A directory can hold more than the database does. A file without a table is
// named in the record, a column without one is left out, and a field is NULL by
// the marker or by being empty where the type has no empty value.
func TestDefinition_ReadsADirectory(t *testing.T) {
	c := qt.New(t)
	dir := writeFiles(c, map[string]string{
		"tenants.csv":                     "id,slug,tier,tags,legacy\n1,,paid,,x\n2,\\N,free,{a},y\n",
		"nested/app.public.gone_away.csv": "id\n1\n",
		"readme.txt":                      "not a table",
	})

	engine, record, err := loadDefinition(c, fixtures(dir, nil, nil), storeShapes())

	c.Assert(err, qt.IsNil)
	c.Assert(record.Skipped, qt.DeepEquals, []string{"nested/app.public.gone_away.csv"})
	c.Assert(record.Tables, qt.HasLen, 1)
	c.Assert(record.Tables[0].SkippedColumns, qt.DeepEquals, []string{"legacy"})
	c.Assert(engine.columns["public.tenants"], qt.DeepEquals, []string{"id", "slug", "tier", "tags"})
	c.Assert(engine.inserted["public.tenants"], qt.DeepEquals, [][]sql.NullString{
		{{String: "1", Valid: true}, {Valid: true}, {String: "paid", Valid: true}, {}},
		{{String: "2", Valid: true}, {}, {String: "free", Valid: true}, {String: "{a}", Valid: true}},
	})
}

func TestDefinition_SelectsFilesByPattern(t *testing.T) {
	tests := []struct {
		name             string
		include, exclude []string
		want             []string
	}{
		{"every file", nil, nil, []string{"tenants.csv"}},
		{"a schema", []string{"public.*"}, nil, []string{"public.tenants.csv"}},
		{"an excluded table", nil, []string{"public.ten*"}, []string{"tenants.csv"}},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			c := qt.New(t)
			files := make(map[string]string)
			for _, name := range tt.want {
				files[name] = "id,slug,tier\n1,a,free\n"
			}
			files["public.invoices.csv"] = "unused\n"
			shapes := storeShapes()
			shapes["public.tenants"] = shapes["tenants"]
			exclude := append([]string{"invoices"}, tt.exclude...)

			_, record, err := loadDefinition(c, fixtures(writeFiles(c, files), tt.include, exclude), shapes)

			c.Assert(err, qt.IsNil)
			c.Assert(record.Tables, qt.HasLen, 1)
			c.Assert(record.Tables[0].File, qt.Equals, tt.want[0])
			c.Assert(record.Skipped, qt.HasLen, 0)
		})
	}
}

func TestDefinition_Directory_FailurePath(t *testing.T) {
	tests := []struct {
		name    string
		files   map[string]string
		exclude []string
		want    string
	}{
		{"no file", map[string]string{"readme.txt": ""}, nil, ".*holds no CSV file that include and exclude select"},
		{"every file excluded", map[string]string{"tenants.csv": "id\n1\n"}, []string{"*"}, ".*holds no CSV file.*"},
		{"no table", map[string]string{"gone.csv": "id\n1\n"}, nil, ".*no file names a table of the database: gone.csv"},
		{"no column", map[string]string{"tenants.csv": "legacy\n1\n"}, nil, ".*tenants.csv holds no column of the table"},
		{"two files for one table", map[string]string{"tenants.csv": "id,slug,tier\n1,a,free\n", "nested/tenants.csv": "id,slug,tier\n2,b,free\n"}, nil,
			".*table tenants is listed twice"},
		{"a name with too many parts", map[string]string{"a.b.c.d.csv": "id\n1\n"}, nil, `.*a.b.c.d.csv names no table.*`},
		{"a pattern that is not one", map[string]string{"tenants.csv": "id\n1\n"}, []string{"[a"}, `.*pattern "\[a" is not valid`},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			c := qt.New(t)
			_, _, err := loadDefinition(c, fixtures(writeFiles(c, tt.files), nil, tt.exclude), storeShapes())
			c.Assert(err, qt.ErrorIs, dataset.ErrRefused)
			c.Assert(err, qt.ErrorMatches, tt.want)
		})
	}
}

// A file that changes between the check before the run and the load is refused.
func TestDefinition_ReopenSeesAChange(t *testing.T) {
	c := qt.New(t)
	dir := writeFiles(c, map[string]string{"tenants.csv": "id\n1\n"})
	pin, err := fixtures(dir, nil, nil).Pin()
	c.Assert(err, qt.IsNil)
	c.Assert(os.WriteFile(filepath.Join(dir, "tenants.csv"), []byte("id\n2\n"), 0o600), qt.IsNil)

	_, err = dataset.ReopenSource(c.Context(), pin)

	c.Assert(err, qt.ErrorIs, dataset.ErrRefused)
	c.Assert(err, qt.ErrorMatches, "fixtures: table tenants: tenants.csv changed after the run validated it: .*")
}
