package dataset_test

import (
	"context"
	"crypto/hmac"
	"crypto/sha256"
	"database/sql"
	"encoding/hex"
	"fmt"
	"maps"
	"slices"
	"strings"
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/migration/internal/dataset"
)

// fakeEngine records inserts and answers Values from what it recorded, so a
// plan's Load can be watched without a database.
type fakeEngine struct {
	inserted map[string][][]sql.NullString
	columns  map[string][]string
}

func newFakeEngine() *fakeEngine {
	return &fakeEngine{inserted: make(map[string][][]sql.NullString), columns: make(map[string][]string)}
}

func (f *fakeEngine) Describe(context.Context, *sql.Tx, string) (dataset.Table, error) {
	return dataset.Table{}, fmt.Errorf("the fake engine describes nothing")
}

func (f *fakeEngine) Insert(_ context.Context, _ *sql.Tx, table dataset.Table, columns []string, rows [][]sql.NullString) error {
	f.columns[table.Name] = columns
	f.inserted[table.Name] = append(f.inserted[table.Name], rows...)
	return nil
}

func (f *fakeEngine) Values(_ context.Context, _ *sql.Tx, table, column string, _ int) ([]string, error) {
	index := slices.Index(f.columns[table], column)
	var values []string
	for _, row := range f.inserted[table] {
		if index >= 0 && row[index].Valid {
			values = append(values, row[index].String)
		}
	}
	slices.Sort(values)
	return values, nil
}

// column returns the inserted values of one column of a table, as text with
// NULL spelled <nil>.
func (f *fakeEngine) column(table, column string) []string {
	index := slices.Index(f.columns[table], column)
	values := make([]string, 0, len(f.inserted[table]))
	for _, row := range f.inserted[table] {
		value := "<nil>"
		if row[index].Valid {
			value = row[index].String
		}
		values = append(values, value)
	}
	return values
}

// shopShapes is a customers, orders and events schema, the shape a catalog
// would report.
func shopShapes() map[string]dataset.Table {
	text := func(name string, maxLength int, notNull bool) dataset.Column {
		return dataset.Column{Name: name, Type: "text", Kind: dataset.KindText, MaxLength: maxLength, NotNull: notNull}
	}
	integer := func(name string, notNull bool) dataset.Column {
		return dataset.Column{Name: name, Type: "integer", Kind: dataset.KindInteger, NotNull: notNull}
	}
	return map[string]dataset.Table{
		"customers": {
			Name:    "public.customers",
			Columns: []dataset.Column{integer("id", true), text("email", 100, true), text("name", 0, false), text("phone", 0, false), text("code", 5, false)},
			Keys: []dataset.Key{
				{Name: "customers_pkey", Columns: []string{"id"}, Primary: true},
				{Name: "customers_email_key", Columns: []string{"email"}},
			},
		},
		"orders": {
			Name:    "public.orders",
			Columns: []dataset.Column{integer("id", true), integer("customer_id", true), text("customer_email", 100, false), integer("amount", true)},
			Keys:    []dataset.Key{{Name: "orders_pkey", Columns: []string{"id"}, Primary: true}},
			ForeignKeys: []dataset.ForeignKey{
				{Name: "orders_customer_id_fkey", Columns: []string{"customer_id"}, Parent: "public.customers", ParentColumns: []string{"id"}},
				{Name: "orders_customer_email_fkey", Columns: []string{"customer_email"}, Parent: "public.customers", ParentColumns: []string{"email"}},
			},
		},
		"events": {
			Name: "public.events",
			Columns: []dataset.Column{
				{Name: "id", Type: "bigint", Kind: dataset.KindInteger, NotNull: true},
				integer("order_id", false), text("kind", 0, true),
				{Name: "score", Type: "numeric", Kind: dataset.KindNumeric},
				{Name: "at", Type: "timestamp with time zone", Kind: dataset.KindTimestamp},
				{Name: "ref", Type: "uuid", Kind: dataset.KindUUID},
				{Name: "total", Type: "integer", Kind: dataset.KindInteger, HasDefault: true, Computed: true},
			},
			Keys: []dataset.Key{{Name: "events_pkey", Columns: []string{"id"}, Primary: true}},
			ForeignKeys: []dataset.ForeignKey{
				{Name: "events_order_id_fkey", Columns: []string{"order_id"}, Parent: "public.orders", ParentColumns: []string{"id"}},
			},
		},
	}
}

// reshaped returns the shapes of [shopShapes] after edit, for a row that needs
// one table to differ.
func reshaped(edit func(map[string]dataset.Table)) map[string]dataset.Table {
	shapes := shopShapes()
	edit(shapes)
	return shapes
}

const (
	customersCSV = "id,email,name,phone\n1,ada@example.com,Ada,+31600000001\n2,bob@example.com,Bob,+31600000002\n" +
		"3,cyd@example.com,Cyd,+31600000003\n4,dee@example.com,Dee,+31600000004\n"
	ordersCSV = "id,customer_id,amount\n10,1,5\n11,2,6\n12,3,7\n13,4,8\n14,1,9\n"
)

// load opens the manifest, plans it against shapes, and loads it into a fake
// engine.
func load(c *qt.C, manifest string, files map[string]string, shapes map[string]dataset.Table) (*fakeEngine, dataset.Record) {
	c.Setenv("PTAH_DATASET_TEST_SALT", testSalt)
	all := map[string]string{"manifest.yaml": manifest}
	maps.Copy(all, files)
	opened, err := dataset.Open(writeDataset(c, all))
	c.Assert(err, qt.IsNil)
	plan, err := opened.Plan(shapes)
	c.Assert(err, qt.IsNil)
	engine := newFakeEngine()
	record, err := plan.Load(context.Background(), nil, engine)
	c.Assert(err, qt.IsNil)
	return engine, record
}

func hmacHex(value string) string {
	mac := hmac.New(sha256.New, []byte(testSalt))
	mac.Write([]byte(value))
	return hex.EncodeToString(mac.Sum(nil))
}

// TestPlan_MasksBeforeWriting reads what reaches the engine: every masked
// column carries the mask's output, no value of a masked column reaches it
// unmasked, and a NULL stays NULL: it is not masked, so a mask whose output
// is wider than its column still loads a column of NULLs.
func TestPlan_MasksBeforeWriting(t *testing.T) {
	c := qt.New(t)
	manifest := "tables:\n  - table: customers\n    csv: customers.csv\n    masks:\n" +
		"      - {columns: [email], method: HASH, salt_env: PTAH_DATASET_TEST_SALT}\n" +
		"      - {columns: [name], method: REDACT}\n" +
		"      - {columns: [phone], method: PARTIAL, keep_right: 2}\n" +
		"      - {columns: [code], method: REDACT, token: '[withheld]'}\n"
	csv := strings.ReplaceAll(strings.Replace(customersCSV, "phone\n", "phone,code\n", 1), "\n", ",\n")
	csv = strings.Replace(csv, "phone,code,\n", "phone,code\n", 1) + "5,eve@example.com,,,\n"

	engine, record := load(c, manifest, map[string]string{"customers.csv": csv}, shopShapes())

	c.Assert(engine.column("public.customers", "email"), qt.DeepEquals, []string{
		hmacHex("ada@example.com"), hmacHex("bob@example.com"), hmacHex("cyd@example.com"), hmacHex("dee@example.com"),
		hmacHex("eve@example.com"),
	})
	c.Assert(engine.column("public.customers", "name"), qt.DeepEquals, []string{"***", "***", "***", "***", "<nil>"})
	c.Assert(engine.column("public.customers", "phone"), qt.DeepEquals, []string{"***01", "***02", "***03", "***04", "<nil>"})
	c.Assert(engine.column("public.customers", "code"), qt.DeepEquals, []string{"<nil>", "<nil>", "<nil>", "<nil>", "<nil>"})
	c.Assert(record.Tables[0].Masks, qt.DeepEquals, []dataset.MaskRecord{
		{Columns: []string{"email"}, Method: "HASH"},
		{Columns: []string{"name"}, Method: "REDACT"},
		{Columns: []string{"phone"}, Method: "PARTIAL", KeepRight: 2},
		{Columns: []string{"code"}, Method: "REDACT"},
	})
	c.Assert(fmt.Sprint(record), qt.Not(qt.Contains), testSalt)
}

// TestPlan_SelectionIgnoresFileOrder samples the same rows from two files
// that hold them in different orders, and a different seed as the control.
func TestPlan_SelectionIgnoresFileOrder(t *testing.T) {
	c := qt.New(t)
	var rows, reversed []string
	for i := 1; i <= 50; i++ {
		rows = append(rows, fmt.Sprintf("%d,user%d@example.com", i, i))
	}
	reversed = slices.Clone(rows)
	slices.Reverse(reversed)
	sampled := func(seed int, body []string) []string {
		manifest := fmt.Sprintf("seed: %d\ntables:\n  - {table: customers, csv: c.csv, sample: {rows: 10}}\n", seed)
		engine, _ := load(c, manifest, map[string]string{"c.csv": "id,email\n" + strings.Join(body, "\n") + "\n"}, shopShapes())
		return engine.column("public.customers", "id")
	}

	forward, backward, otherSeed := sampled(7, rows), sampled(7, reversed), sampled(8, rows)

	c.Assert(forward, qt.HasLen, 10)
	c.Assert(backward, qt.DeepEquals, forward)
	c.Assert(otherSeed, qt.Not(qt.DeepEquals), forward)
}

// TestPlan_KeepsOnlyChildrenOfKeptParents samples customers and loads every
// order whose customer was kept, and none whose customer was not.
func TestPlan_KeepsOnlyChildrenOfKeptParents(t *testing.T) {
	c := qt.New(t)
	manifest := "tables:\n  - {table: orders, csv: orders.csv}\n  - {table: customers, csv: customers.csv, sample: {rows: 2}}\n"

	engine, record := load(c, manifest, map[string]string{"customers.csv": customersCSV, "orders.csv": ordersCSV}, shopShapes())

	kept := engine.column("public.customers", "id")
	c.Assert(kept, qt.HasLen, 2)
	var customerIDs []string
	for _, line := range strings.Split(strings.TrimSpace(ordersCSV), "\n")[1:] {
		customerIDs = append(customerIDs, strings.Split(line, ",")[1])
	}
	want := slices.DeleteFunc(customerIDs, func(id string) bool { return !slices.Contains(kept, id) })
	got := engine.column("public.orders", "customer_id")
	slices.Sort(got)
	slices.Sort(want)
	c.Assert(got, qt.DeepEquals, want)
	c.Assert(record.Tables[0].Table, qt.Equals, "public.customers")
	c.Assert(record.Tables[1].RowsWithoutParent, qt.Equals, 5-len(want))
	c.Assert(record.Tables[1].RowsLoaded, qt.Equals, len(want))
}

// TestPlan_MaskedForeignKeysStillJoin masks a key and the foreign key that
// references it alike, and every child value still names a parent value.
func TestPlan_MaskedForeignKeysStillJoin(t *testing.T) {
	c := qt.New(t)
	hash := "{columns: [%s], method: HASH, salt_env: PTAH_DATASET_TEST_SALT}"
	manifest := "tables:\n  - table: customers\n    csv: customers.csv\n    masks: [" + fmt.Sprintf(hash, "email") + "]\n" +
		"  - table: orders\n    csv: orders.csv\n    masks: [" + fmt.Sprintf(hash, "customer_email") + "]\n"
	orders := "id,customer_id,customer_email,amount\n10,1,ada@example.com,5\n11,2,bob@example.com,6\n"

	engine, _ := load(c, manifest, map[string]string{"customers.csv": customersCSV, "orders.csv": orders}, shopShapes())

	parents := engine.column("public.customers", "email")
	for _, child := range engine.column("public.orders", "customer_email") {
		c.Assert(parents, qt.Contains, child)
	}
	c.Assert(engine.column("public.orders", "customer_email"), qt.DeepEquals,
		[]string{hmacHex("ada@example.com"), hmacHex("bob@example.com")})
}

// TestPlan_GeneratesRepeatably generates a table twice with one seed and once
// with another, and checks the generators' contracts.
func TestPlan_GeneratesRepeatably(t *testing.T) {
	c := qt.New(t)
	manifest := func(seed int) string {
		return fmt.Sprintf("seed: %d\ntables:\n  - {table: orders, csv: orders.csv}\n", seed) +
			"  - table: events\n    generate:\n      rows: 200\n      columns:\n" +
			"        - {column: id, sequence: {start: 100, step: 2}}\n" +
			"        - {column: order_id, reference: {distribution: zipf, s: 1.5}, null_rate: 0.25}\n" +
			"        - {column: kind, choice: {values: [view, buy], weights: [3, 1]}}\n" +
			"        - {column: score, normal: {mean: 50, stddev: 5}}\n" +
			"        - {column: at, uniform: {min: '2024-01-01', max: '2024-01-31'}}\n" +
			"        - {column: ref, uuid: {}}\n"
	}
	files := map[string]string{"orders.csv": ordersCSV}
	shapes := shopShapes()
	delete(shapes, "customers")
	orders := shapes["orders"]
	orders.ForeignKeys = nil
	shapes["orders"] = orders

	first, _ := load(c, manifest(3), files, shapes)
	second, _ := load(c, manifest(3), files, shapes)
	other, _ := load(c, manifest(4), files, shapes)

	c.Assert(second.inserted, qt.DeepEquals, first.inserted)
	c.Assert(other.column("public.events", "kind"), qt.Not(qt.DeepEquals), first.column("public.events", "kind"))
	ids := first.column("public.events", "id")
	c.Assert(ids[0], qt.Equals, "100")
	c.Assert(ids[199], qt.Equals, "498")
	orderIDs := first.column("public.events", "order_id")
	referenced := slices.DeleteFunc(slices.Clone(orderIDs), func(value string) bool { return value == "<nil>" })
	for _, value := range referenced {
		c.Assert([]string{"10", "11", "12", "13", "14"}, qt.Contains, value)
	}
	nulls := len(orderIDs) - len(referenced)
	c.Assert(nulls > 20 && nulls < 80, qt.IsTrue, qt.Commentf("%d NULLs of 200 at a rate of 0.25", nulls))
	for _, value := range first.column("public.events", "at") {
		c.Assert(value, qt.Matches, `2024-01-\d\dT\d\d:\d\d:\d\dZ`)
	}
	for _, value := range first.column("public.events", "ref") {
		c.Assert(value, qt.Matches, `[0-9a-f]{8}-[0-9a-f]{4}-4[0-9a-f]{3}-[89ab][0-9a-f]{3}-[0-9a-f]{12}`)
	}
	c.Assert(slices.Compact(slices.Sorted(slices.Values(first.column("public.events", "kind")))), qt.DeepEquals, []string{"buy", "view"})
}

// TestPlan_FailurePath covers the refusals that need the tables' shapes. A
// refusal comes before Load, so no row is written.
func TestPlan_FailurePath(t *testing.T) {
	hash := "{columns: [%s], method: HASH, salt_env: PTAH_DATASET_TEST_SALT}"
	tests := []struct {
		name     string
		manifest string
		files    map[string]string
		shapes   map[string]dataset.Table
		wantErr  string
	}{
		{
			name:     "a REDACT mask on a unique column",
			manifest: "tables:\n  - {table: customers, csv: c.csv, masks: [{columns: [email], method: REDACT}]}\n",
			files:    map[string]string{"c.csv": customersCSV},
			wantErr:  `table public.customers: column email is part of a key, and a REDACT mask can give two rows one value; mask it with HASH`,
		},
		{
			name:     "a HASH mask on a key column too narrow for it",
			manifest: "tables:\n  - {table: customers, csv: c.csv, masks: [" + fmt.Sprintf(hash, "email") + "]}\n",
			files:    map[string]string{"c.csv": customersCSV},
			shapes: reshaped(func(shapes map[string]dataset.Table) {
				shapes["customers"].Columns[1].MaxLength = 20
			}),
			wantErr: `table public.customers: column email is part of a key, and its 20 characters cannot hold the 64 digits of a HASH mask`,
		},
		{
			name:     "a mask on a column that is not text",
			manifest: "tables:\n  - {table: customers, csv: c.csv, masks: [{columns: [id], method: REDACT}]}\n",
			files:    map[string]string{"c.csv": customersCSV},
			wantErr:  `table public.customers: a REDACT mask writes text, and column id has type integer`,
		},
		{
			name: "a foreign key masked on one side only",
			manifest: "tables:\n  - {table: customers, csv: c.csv, masks: [" + fmt.Sprintf(hash, "email") + "]}\n" +
				"  - {table: orders, csv: o.csv}\n",
			files:   map[string]string{"c.csv": customersCSV, "o.csv": "id,customer_id,customer_email,amount\n10,1,ada@example.com,5\n"},
			wantErr: `public.orders.customer_email references public.customers.email, and the two are masked differently; .*`,
		},
		{
			name:     "a self reference",
			manifest: "tables:\n  - {table: customers, csv: c.csv}\n",
			files:    map[string]string{"c.csv": "id,email,referrer\n1,a@example.com,\n"},
			shapes: reshaped(func(shapes map[string]dataset.Table) {
				table := shapes["customers"]
				table.Columns = append(table.Columns, dataset.Column{Name: "referrer", Type: "integer", Kind: dataset.KindInteger})
				table.ForeignKeys = []dataset.ForeignKey{{Name: "customers_referrer_fkey", Columns: []string{"referrer"}, Parent: "public.customers", ParentColumns: []string{"id"}}}
				shapes["customers"] = table
			}),
			wantErr: `table public.customers references itself through customers_referrer_fkey, and the loader does not order rows within a table`,
		},
		{
			name:     "a reference cycle",
			manifest: "tables:\n  - {table: customers, csv: c.csv}\n  - {table: orders, csv: o.csv}\n",
			files:    map[string]string{"c.csv": "id,email,last_order\n1,a@example.com,10\n", "o.csv": "id,customer_id,amount\n10,1,5\n"},
			shapes: reshaped(func(shapes map[string]dataset.Table) {
				table := shapes["customers"]
				table.Columns = append(table.Columns, dataset.Column{Name: "last_order", Type: "integer", Kind: dataset.KindInteger})
				table.ForeignKeys = []dataset.ForeignKey{{Name: "customers_last_order_fkey", Columns: []string{"last_order"}, Parent: "public.orders", ParentColumns: []string{"id"}}}
				shapes["customers"] = table
			}),
			wantErr: `the foreign keys between public.customers, public.orders form a cycle, and the loader writes parents first`,
		},
		{
			name:     "a file child of a generated parent",
			manifest: "tables:\n  - {table: customers, generate: {rows: 2, columns: [{column: id, sequence: {}}, {column: email, sequence: {prefix: u}}]}}\n  - {table: orders, csv: o.csv}\n",
			files:    map[string]string{"o.csv": "id,customer_id,amount\n10,1,5\n"},
			wantErr:  `table public.orders reads orders_customer_id_fkey from a file, and its parent public.customers is generated; .*`,
		},
		{
			name:     "a duplicate key in the file",
			manifest: "tables:\n  - {table: customers, csv: c.csv}\n",
			files:    map[string]string{"c.csv": "id,email\n1,a@example.com\n2,b@example.com\n1,c@example.com\n"},
			wantErr:  `table public.customers: c.csv lines 2 and 4 have the same value of key customers_pkey`,
		},
		{
			name:     "a mask output longer than its column",
			manifest: "tables:\n  - {table: customers, csv: c.csv, masks: [{columns: [code], method: PARTIAL, keep_right: 3}]}\n",
			files:    map[string]string{"c.csv": "id,email,code\n1,a@example.com,ab\n2,b@example.com,abcdef\n"},
			wantErr:  `table public.customers: line 3: the PARTIAL mask makes column code longer than its 5 characters`,
		},
		{
			name:     "a column the table does not have",
			manifest: "tables:\n  - {table: customers, csv: c.csv}\n",
			files:    map[string]string{"c.csv": "id,email,age\n1,a@example.com,3\n"},
			wantErr:  `table public.customers: the table has no column age`,
		},
		{
			name:     "a computed column",
			manifest: "tables:\n  - {table: events, generate: {rows: 1, columns: [{column: id, sequence: {}}, {column: kind, text: {length: 3}}, {column: total, sequence: {}}]}}\n",
			wantErr:  `table public.events: column total is computed by the server, and an insert cannot name it`,
		},
		{
			name:     "a required column without a value",
			manifest: "tables:\n  - {table: orders, csv: o.csv}\n",
			files:    map[string]string{"o.csv": "id,customer_id\n10,1\n"},
			wantErr:  `table public.orders: column amount is NOT NULL, has no default, and the dataset gives it no value`,
		},
		{
			name:     "a null rate on a NOT NULL column",
			manifest: "tables:\n  - {table: events, generate: {rows: 1, columns: [{column: id, sequence: {}}, {column: kind, text: {length: 3}, null_rate: 0.5}]}}\n",
			wantErr:  `table public.events: column kind: null_rate makes NULLs, and the column is NOT NULL`,
		},
		{
			name:     "a generator that does not write the column's type",
			manifest: "tables:\n  - {table: events, generate: {rows: 1, columns: [{column: id, text: {length: 3}}, {column: kind, text: {length: 3}}]}}\n",
			wantErr:  `table public.events: column id: text does not write type bigint; it writes text`,
		},
		{
			name:     "a uniform range that does not parse for the type",
			manifest: "tables:\n  - {table: events, generate: {rows: 1, columns: [{column: id, uniform: {min: a, max: b}}, {column: kind, text: {length: 3}}]}}\n",
			wantErr:  `table public.events: column id: uniform.min and uniform.max must both be integer values`,
		},
		{
			name:     "a generated key with no unique source",
			manifest: "tables:\n  - {table: events, generate: {rows: 1, columns: [{column: id, uniform: {min: 1, max: 9}}, {column: kind, text: {length: 3}}]}}\n",
			wantErr:  `table public.events: key events_pkey needs a column generated by sequence or uuid, or an omitted identity column`,
		},
		{
			name:     "a generated foreign key column without reference",
			manifest: "tables:\n  - {table: events, generate: {rows: 1, columns: [{column: id, sequence: {}}, {column: kind, text: {length: 3}}, {column: order_id, uniform: {min: 1, max: 9}}]}}\n",
			wantErr:  `table public.events: column order_id is in foreign key events_order_id_fkey; generate it with reference, .*`,
		},
		{
			name:     "a reference on a column that starts no foreign key",
			manifest: "tables:\n  - {table: events, generate: {rows: 1, columns: [{column: id, sequence: {}}, {column: kind, reference: {}}]}}\n",
			wantErr:  `table public.events: column kind is generated by reference, and no single-column foreign key starts at it`,
		},
		{
			name:     "a conditional unique index on a masked table",
			manifest: "tables:\n  - {table: customers, csv: c.csv, masks: [{columns: [name], method: REDACT}]}\n",
			files:    map[string]string{"c.csv": customersCSV},
			shapes: reshaped(func(shapes map[string]dataset.Table) {
				table := shapes["customers"]
				table.Keys = append(table.Keys, dataset.Key{Name: "customers_lower_name", Conditional: true})
				shapes["customers"] = table
			}),
			wantErr: `table public.customers: unique index customers_lower_name has a predicate or an expression, which masked rows cannot be checked against`,
		},
		{
			name:     "two names for one table",
			manifest: "tables:\n  - {table: customers, csv: c.csv}\n  - {table: public.customers, csv: c.csv}\n",
			files:    map[string]string{"c.csv": customersCSV},
			shapes: reshaped(func(shapes map[string]dataset.Table) {
				shapes["public.customers"] = shapes["customers"]
			}),
			wantErr: `customers and public.customers name the same table public.customers`,
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			c.Setenv("PTAH_DATASET_TEST_SALT", testSalt)
			files := map[string]string{"manifest.yaml": test.manifest}
			maps.Copy(files, test.files)
			opened, err := dataset.Open(writeDataset(c, files))
			c.Assert(err, qt.IsNil)
			shapes := shopShapes()
			maps.Copy(shapes, test.shapes)

			plan, err := opened.Plan(shapes)

			c.Assert(err, qt.ErrorIs, dataset.ErrRefused)
			c.Assert(err, qt.ErrorMatches, test.wantErr)
			c.Assert(err.Error(), qt.Not(qt.Contains), "@example.com")
			c.Assert(plan, qt.IsNil)
		})
	}
}
