package dataset_test

import (
	"context"
	"crypto/hmac"
	"crypto/sha256"
	"database/sql"
	"encoding/hex"
	"errors"
	"fmt"
	"iter"
	"maps"
	"slices"
	"strconv"
	"strings"
	"testing"
	"unicode/utf8"

	qt "github.com/frankban/quicktest"

	"ptah.run/migration/internal/dataset"
)

// fakeEngine records inserts and answers Values from what it recorded, so a
// plan's Load can be watched without a database. It compares an integer
// column by its number and a fixed-length character column without trailing
// spaces, and calls a value changed that is longer than its column or has more
// decimals than its scale: enough of a server's rules to tell a loader that
// asks it from one that compares text itself.
type fakeEngine struct {
	inserted map[string][][]sql.NullString
	columns  map[string][]string
	// calls lists the Prepare, Insert, Finish and Advance calls in order, as
	// "prepare", "insert TABLE", "finish" and "advance TABLE".
	calls []string
	// refuse makes Insert into a table fail with the error given.
	refuse map[string]error
	// discarded is how many of a table's rows Insert reports as not stored.
	discarded map[string]int
	// unreadable makes Classes and Changes fail on a value, as a server
	// fails to read one, naming its index.
	unreadable string
	// replayed holds, for each table, the rows of a second pass over the
	// batches, which Insert makes as an engine does when it writes a table
	// again after a rollback.
	replayed map[string][][]sql.NullString
}

func newFakeEngine() *fakeEngine {
	return &fakeEngine{
		inserted: make(map[string][][]sql.NullString), columns: make(map[string][]string), refuse: make(map[string]error),
		replayed: make(map[string][][]sql.NullString), discarded: make(map[string]int),
	}
}

func (f *fakeEngine) Prepare(context.Context, *sql.Tx) error {
	f.calls = append(f.calls, "prepare")
	return nil
}

func (f *fakeEngine) Finish(context.Context, *sql.Tx) error {
	f.calls = append(f.calls, "finish")
	return nil
}

func (f *fakeEngine) Redact(err error) error { return err }

// unreadableError names the index of the first value the fake engine cannot
// read, as a server engine locates one.
func (f *fakeEngine) unreadableError(values []string) error {
	if f.unreadable == "" {
		return nil
	}
	if index := slices.Index(values, f.unreadable); index >= 0 {
		return &dataset.RowError{First: index, Last: index, Err: errors.New("the server refused it with SQLSTATE 22P02")}
	}
	return nil
}

func (f *fakeEngine) Describe(context.Context, *sql.Tx, string) (dataset.Table, error) {
	return dataset.Table{}, fmt.Errorf("the fake engine describes nothing")
}

func (f *fakeEngine) Classes(_ context.Context, _ *sql.Tx, columns []dataset.Column, tuples [][]string) ([]int64, error) {
	firsts := make([]string, 0, len(tuples))
	for _, tuple := range tuples {
		firsts = append(firsts, tuple[0])
	}
	if err := f.unreadableError(firsts); err != nil {
		return nil, err
	}
	classes := make([]int64, 0, len(tuples))
	seen := make(map[string]int64)
	for _, tuple := range tuples {
		normalized := make([]string, len(tuple))
		for i, value := range tuple {
			normalized[i] = value
			number, err := strconv.ParseInt(value, 10, 64)
			if columns[i].Kind == dataset.KindInteger && err == nil {
				normalized[i] = strconv.FormatInt(number, 10)
			}
			if columns[i].BlankPadded {
				normalized[i] = strings.TrimRight(value, " ")
			}
			if columns[i].Collation == `"ci"` {
				normalized[i] = strings.ToLower(value)
			}
		}
		key := strings.Join(normalized, "\x00")
		if _, found := seen[key]; !found {
			seen[key] = int64(len(seen) + 1)
		}
		classes = append(classes, seen[key])
	}
	return classes, nil
}

func (f *fakeEngine) Changes(_ context.Context, _ *sql.Tx, column dataset.Column, values []string) ([]dataset.Change, error) {
	if err := f.unreadableError(values); err != nil {
		return nil, err
	}
	var changed []dataset.Change
	for i, value := range values {
		_, decimals, _ := strings.Cut(value, ".")
		tooLong := column.MaxLength > 0 && utf8.RuneCountInString(value) > column.MaxLength
		rounded := column.Bounded && column.Kind == dataset.KindNumeric && len(decimals) > column.Scale
		number, err := strconv.ParseInt(value, 10, 64)
		pastSequence := err == nil && slices.ContainsFunc(column.Sequences, func(s dataset.Sequence) bool { return number > s.Max })
		switch {
		case tooLong || rounded:
			changed = append(changed, dataset.Change{Index: i, Reason: "type " + column.Type + " would store it rounded, cut or padded"})
		case column.Rewrites && strings.EqualFold(value, "now"):
			changed = append(changed, dataset.Change{Index: i, Reason: "it names a moment the clock decides"})
		case pastSequence:
			changed = append(changed, dataset.Change{Index: i, Reason: "it lies past the end of a sequence"})
		}
	}
	return changed, nil
}

// Insert records one "insert TABLE" call per batch, then passes over the
// batches a second time into replayed.
func (f *fakeEngine) Insert(_ context.Context, _ *sql.Tx, table dataset.Table, columns []string,
	batches iter.Seq2[[][]sql.NullString, error],
) (int, error) {
	for rows, err := range batches {
		if err != nil {
			return 0, err
		}
		f.calls = append(f.calls, "insert "+table.Name)
		if err := f.refuse[table.Name]; err != nil {
			return 0, err
		}
		f.columns[table.Name] = columns
		f.inserted[table.Name] = append(f.inserted[table.Name], copyRows(rows)...)
	}
	for rows, err := range batches {
		if err != nil {
			return 0, err
		}
		f.replayed[table.Name] = append(f.replayed[table.Name], copyRows(rows)...)
	}
	return len(f.inserted[table.Name]) - f.discarded[table.Name], nil
}

// copyRows copies a batch, which the loader reuses for the next one.
func copyRows(rows [][]sql.NullString) [][]sql.NullString {
	copied := make([][]sql.NullString, len(rows))
	for i, row := range rows {
		copied[i] = slices.Clone(row)
	}
	return copied
}

func (f *fakeEngine) Advance(_ context.Context, _ *sql.Tx, table dataset.Table, _ []string) error {
	f.calls = append(f.calls, "advance "+table.Name)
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
		if maxLength == 0 {
			return dataset.Column{Name: name, Type: "text", Kind: dataset.KindText, NotNull: notNull}
		}
		return dataset.Column{
			Name: name, Type: fmt.Sprintf("character varying(%d)", maxLength), Kind: dataset.KindText,
			MaxLength: maxLength, Bounded: true, NotNull: notNull,
		}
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
	engine := newFakeEngine()
	record, err := loadInto(c, engine, manifest, files, shapes)
	c.Assert(err, qt.IsNil)
	return engine, record
}

// loadInto opens the manifest, plans it against shapes, and loads it into
// engine, returning the error of the load.
func loadInto(c *qt.C, engine *fakeEngine, manifest string, files map[string]string, shapes map[string]dataset.Table) (dataset.Record, error) {
	planned := plan(c, manifest, files, shapes)
	return planned.Load(context.Background(), nil, engine)
}

// plan opens the manifest and plans it against shapes.
func plan(c *qt.C, manifest string, files map[string]string, shapes map[string]dataset.Table) *dataset.Plan {
	c.Setenv("PTAH_DATASET_TEST_SALT", testSalt)
	all := map[string]string{"manifest.yaml": manifest}
	maps.Copy(all, files)
	opened, err := dataset.Open(writeDataset(c, all))
	c.Assert(err, qt.IsNil)
	plan, err := opened.Plan(context.Background(), nil, newFakeEngine(), shapes)
	c.Assert(err, qt.IsNil)
	return plan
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

// TestPlan_DrawsTheSameReferencesOnASecondPass passes over a generated
// table's batches twice, as an engine does when it writes the table again
// after a rollback, and gets the reference values of the first pass, across
// more than one batch: a stream that kept drawing would give others.
func TestPlan_DrawsTheSameReferencesOnASecondPass(t *testing.T) {
	c := qt.New(t)
	manifest := "tables:\n  - {table: orders, csv: orders.csv}\n" +
		"  - table: events\n    generate:\n      rows: 2500\n      columns:\n" +
		"        - {column: id, sequence: {}}\n" +
		"        - {column: order_id, reference: {distribution: zipf, s: 1.5}, null_rate: 0.25}\n" +
		"        - {column: kind, text: {length: 3}}\n"
	shapes := shopShapes()
	delete(shapes, "customers")
	orders := shapes["orders"]
	orders.ForeignKeys = nil
	shapes["orders"] = orders

	engine, _ := load(c, manifest, map[string]string{"orders.csv": ordersCSV}, shapes)

	c.Assert(engine.inserted["public.events"], qt.HasLen, 2500)
	c.Assert(engine.replayed["public.events"], qt.DeepEquals, engine.inserted["public.events"])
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
			name:     "a null rate on a NOT NULL column with a default",
			manifest: "tables:\n  - {table: events, generate: {rows: 1, columns: [{column: id, sequence: {}}, {column: kind, text: {length: 3}, null_rate: 0.5}]}}\n",
			shapes: reshaped(func(shapes map[string]dataset.Table) {
				shapes["events"].Columns[2].HasDefault = true
			}),
			wantErr: `table public.events: column kind: null_rate makes NULLs, and the column is NOT NULL`,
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
			name:     "two spellings of one key",
			manifest: "tables:\n  - {table: customers, csv: c.csv}\n",
			files:    map[string]string{"c.csv": "id,email\n1,a@example.com\n01,b@example.com\n"},
			wantErr:  `table public.customers: c.csv lines 2 and 3 have the same value of key customers_pkey`,
		},
		{
			name:     "a value its column would cut",
			manifest: "tables:\n  - {table: customers, csv: c.csv}\n",
			files:    map[string]string{"c.csv": "id,email,code\n1,a@example.com,abc\n2,b@example.com,abcdef\n"},
			wantErr:  `table public.customers: c.csv line 3: column code: type character varying\(5\) would store it rounded, cut or padded`,
		},
		{
			name: "a generated value its column would round",
			manifest: "tables:\n  - {table: events, generate: {rows: 2, columns: [{column: id, sequence: {}}, {column: kind, text: {length: 3}}, " +
				"{column: score, choice: {values: ['1.5', '1.005']}}]}}\n",
			shapes: reshaped(func(shapes map[string]dataset.Table) {
				shapes["events"].Columns[3] = dataset.Column{Name: "score", Type: "numeric(6,2)", Kind: dataset.KindNumeric, Bounded: true, Scale: 2}
			}),
			wantErr: `table public.events: generated row \d: column score: type numeric\(6,2\) would store it rounded, cut or padded`,
		},
		{
			name:     "a value past the end of the sequence that numbers its column",
			manifest: "tables:\n  - {table: customers, csv: c.csv}\n",
			files:    map[string]string{"c.csv": "id,email\n1,a@example.com\n3000000000,b@example.com\n"},
			shapes: reshaped(func(shapes map[string]dataset.Table) {
				shapes["customers"].Columns[0].Sequences = []dataset.Sequence{
					{Name: "public.customers_id_seq", Type: "integer", Ascending: true, Min: 1, Max: 2147483647},
				}
			}),
			wantErr: `table public.customers: c.csv line 3: column id: it lies past the end of a sequence`,
		},
		{
			name:     "an empty value in a column the server numbers",
			manifest: "tables:\n  - {table: customers, csv: c.csv}\n",
			files:    map[string]string{"c.csv": "id,email,name\n1,a@example.com,Ada\n,b@example.com,Bob\n"},
			shapes: reshaped(func(shapes map[string]dataset.Table) {
				shapes["customers"].Columns[0].HasDefault = true
				shapes["customers"].Columns[0].UniqueDefault = true
			}),
			wantErr: `table public.customers: c.csv line 3: column id is numbered by the server and the value is empty; ` +
				`leave the column out of the file so the server numbers the rows, or fill it`,
		},
		{
			name:     "an empty value in a NOT NULL column with a default",
			manifest: "tables:\n  - {table: customers, csv: c.csv}\n",
			files:    map[string]string{"c.csv": "id,email,name\n1,a@example.com,Ada\n2,b@example.com,\n"},
			shapes: reshaped(func(shapes map[string]dataset.Table) {
				shapes["customers"].Columns[2].NotNull = true
				shapes["customers"].Columns[2].HasDefault = true
			}),
			wantErr: `table public.customers: c.csv line 3: column name is NOT NULL with a default and the value is empty; ` +
				`leave the column out of the file so the server writes its default, or fill it`,
		},
		{
			name:     "a masked key under a nondeterministic index collation",
			manifest: "tables:\n  - {table: customers, csv: c.csv, masks: [" + fmt.Sprintf(hash, "email") + "]}\n",
			files:    map[string]string{"c.csv": customersCSV},
			shapes: reshaped(func(shapes map[string]dataset.Table) {
				shapes["customers"].Keys[1].Collations = []string{`public."case_insensitive"`}
				shapes["customers"].Keys[1].Nondeterministic = true
			}),
			wantErr: `table public.customers: column email is part of key customers_email_key, whose collation is nondeterministic: .*`,
		},
		{
			name:     "a masked foreign key whose parent the dataset does not load",
			manifest: "tables:\n  - {table: orders, csv: o.csv, masks: [" + fmt.Sprintf(hash, "customer_email") + "]}\n",
			files:    map[string]string{"o.csv": "id,customer_id,customer_email,amount\n10,1,ada@example.com,5\n"},
			wantErr: `public.orders.customer_email is masked, and orders_customer_email_fkey references public.customers, ` +
				`which the dataset does not load; a masked value names no row the table already holds`,
		},
		{
			name:     "a masked key under a nondeterministic collation",
			manifest: "tables:\n  - {table: customers, csv: c.csv, masks: [" + fmt.Sprintf(hash, "email") + "]}\n",
			files:    map[string]string{"c.csv": customersCSV},
			shapes: reshaped(func(shapes map[string]dataset.Table) {
				shapes["customers"].Columns[1].Collation = `public."case_insensitive"`
				shapes["customers"].Columns[1].Nondeterministic = true
			}),
			wantErr: `table public.customers: column email is part of a key, and its collation public."case_insensitive" is nondeterministic: .*`,
		},
		{
			name: "a uniform range of 2^53 values or more",
			manifest: "tables:\n  - {table: orders, generate: {rows: 1, columns: [{column: id, sequence: {}}, " +
				"{column: amount, uniform: {min: -4503599627370496, max: 4503599627370497}}]}}\n",
			shapes: reshaped(func(shapes map[string]dataset.Table) {
				orders := shapes["orders"]
				orders.ForeignKeys = nil
				orders.Columns[1].NotNull = false
				shapes["orders"] = orders
			}),
			wantErr: `table public.orders: column amount: uniform.min and uniform.max span 2\^53 or more values`,
		},
		{
			name: "a uniform bound beyond 2^53",
			manifest: "tables:\n  - {table: orders, generate: {rows: 1, columns: [{column: id, sequence: {}}, " +
				"{column: amount, uniform: {min: 0, max: 9007199254740993}}]}}\n",
			shapes: reshaped(func(shapes map[string]dataset.Table) {
				orders := shapes["orders"]
				orders.ForeignKeys = nil
				orders.Columns[1].NotNull = false
				shapes["orders"] = orders
			}),
			wantErr: `table public.orders: column amount: uniform.min and uniform.max must lie between -2\^53 and 2\^53, .*`,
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

			plan, err := opened.Plan(context.Background(), nil, newFakeEngine(), shapes)

			c.Assert(err, qt.ErrorIs, dataset.ErrRefused)
			c.Assert(err, qt.ErrorMatches, test.wantErr)
			c.Assert(err.Error(), qt.Not(qt.Contains), "@example.com")
			c.Assert(plan, qt.IsNil)
		})
	}
}

// TestPlan_ComparesKeysAsTheEngineDoes loads an order whose customer is
// written 01 and the customer 1: the engine holds them equal, so the order
// keeps its parent, where a comparison of text would drop it as an orphan.
func TestPlan_ComparesKeysAsTheEngineDoes(t *testing.T) {
	c := qt.New(t)
	manifest := "tables:\n  - {table: orders, csv: orders.csv}\n  - {table: customers, csv: customers.csv}\n"
	orders := "id,customer_id,amount\n10,01,5\n11,2,6\n"

	engine, record := load(c, manifest, map[string]string{"customers.csv": customersCSV, "orders.csv": orders}, shopShapes())

	c.Assert(engine.column("public.orders", "customer_id"), qt.DeepEquals, []string{"01", "2"})
	c.Assert(record.Tables[1].RowsWithoutParent, qt.Equals, 0)
}

// TestPlan_MasksFixedLengthKeysWithoutPadding masks a fixed-length character
// key and its foreign key, one side written with trailing spaces. The column
// ignores them, so both sides mask to one digest and the order keeps its
// customer.
func TestPlan_MasksFixedLengthKeysWithoutPadding(t *testing.T) {
	c := qt.New(t)
	hash := "{columns: [%s], method: HASH, salt_env: PTAH_DATASET_TEST_SALT}"
	manifest := "tables:\n  - table: customers\n    csv: customers.csv\n    masks: [" + fmt.Sprintf(hash, "email") + "]\n" +
		"  - table: orders\n    csv: orders.csv\n    masks: [" + fmt.Sprintf(hash, "customer_email") + "]\n"
	orders := "id,customer_id,customer_email,amount\n10,1,ada@example.com   ,5\n"
	shapes := reshaped(func(shapes map[string]dataset.Table) {
		for _, place := range []struct {
			table string
			index int
		}{{"customers", 1}, {"orders", 2}} {
			column := &shapes[place.table].Columns[place.index]
			column.Type, column.MaxLength, column.BlankPadded = "character(64)", 64, true
		}
	})

	engine, record := load(c, manifest, map[string]string{"customers.csv": customersCSV, "orders.csv": orders}, shapes)

	c.Assert(engine.column("public.orders", "customer_email"), qt.DeepEquals, []string{hmacHex("ada@example.com")})
	c.Assert(record.Tables[1].RowsWithoutParent, qt.Equals, 0)
}

// TestPlan_GeneratesNumbersAtTheColumnScale generates into a numeric column
// with a scale of 2: every value is written with two decimals, so the column
// has nothing to round and the check that refuses rounding passes.
func TestPlan_GeneratesNumbersAtTheColumnScale(t *testing.T) {
	c := qt.New(t)
	manifest := "tables:\n  - {table: events, generate: {rows: 50, columns: [{column: id, sequence: {}}, {column: kind, text: {length: 3}}, " +
		"{column: score, normal: {mean: 50, stddev: 5}}]}}\n"
	shapes := reshaped(func(shapes map[string]dataset.Table) {
		shapes["events"].Columns[3] = dataset.Column{Name: "score", Type: "numeric(6,2)", Kind: dataset.KindNumeric, Bounded: true, Scale: 2}
	})

	engine, _ := load(c, manifest, nil, shapes)

	for _, value := range engine.column("public.events", "score") {
		c.Assert(value, qt.Matches, `\d+\.\d\d`)
	}
}

// normalManifest generates 20 rows of events whose column score draws from the
// normal distribution given.
func normalManifest(parameters string) string {
	return "tables:\n  - {table: events, generate: {rows: 20, columns: [{column: id, sequence: {}}, {column: kind, text: {length: 3}}, " +
		"{column: score, normal: {" + parameters + "}}]}}\n"
}

// scoreColumn is the shapes of the shop schema with column as events.score.
func scoreColumn(column dataset.Column) map[string]dataset.Table {
	column.Name = "score"
	return reshaped(func(shapes map[string]dataset.Table) { shapes["events"].Columns[3] = column })
}

var (
	bigintColumn  = dataset.Column{Type: "bigint", Kind: dataset.KindInteger}
	numericColumn = dataset.Column{Type: "numeric", Kind: dataset.KindNumeric}
	realColumn    = dataset.Column{Type: "real", Kind: dataset.KindNumeric, Float32: true}
	scaledColumn  = dataset.Column{Type: "numeric(1000,2)", Kind: dataset.KindNumeric, Bounded: true, Scale: 2}
)

// TestPlan_NormalNearTheRangeOfItsColumn_HappyPath draws around values close to
// the ends of the range a column's kind holds, with a spread too small to leave
// the value a float64 rounds to.
func TestPlan_NormalNearTheRangeOfItsColumn_HappyPath(t *testing.T) {
	tests := []struct {
		name, parameters string
		column           dataset.Column
		want             string
	}{
		{"the smallest integer", "mean: -9223372036854775808, stddev: 1", bigintColumn, "-9223372036854775808"},
		{"the largest float64 below 2^63", "mean: 9223372036854774784, stddev: 1", bigintColumn, "9223372036854774784"},
		{"a numeric past the integers", "mean: 1e30, stddev: 1", numericColumn, "1e+30"},
		{"the largest real", "mean: 3.4028234663852886e+38, stddev: 1", realColumn, "3.4028235e+38"},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)

			engine, _ := load(c, normalManifest(test.parameters), nil, scoreColumn(test.column))

			c.Assert(slices.Compact(engine.column("public.events", "score")), qt.DeepEquals, []string{test.want})
		})
	}
}

// TestPlan_NormalPastTheRangeOfItsColumn_FailurePath draws values the column's
// kind does not hold. The plan refuses the first of them, so no row is written.
func TestPlan_NormalPastTheRangeOfItsColumn_FailurePath(t *testing.T) {
	const (
		integer = `table public.events: column score: generated row \d+: normal drew a value outside the range of a 64-bit integer`
		float   = `table public.events: column score: generated row \d+: normal drew a value outside the range of a floating-point number`
	)
	tests := []struct {
		name, parameters string
		column           dataset.Column
		wantErr          string
	}{
		{"2^63", "mean: 9223372036854775808, stddev: 1", bigintColumn, integer},
		{"far above", "mean: 1e30, stddev: 1", bigintColumn, integer},
		{"below the smallest integer", "mean: -9223372036854777856, stddev: 1", bigintColumn, integer},
		{"a spread past the range", "mean: 0, stddev: 1e30", bigintColumn, integer},
		{"a spread past a float64", "mean: 1e308, stddev: 1e308", numericColumn, float},
		{"the same at a scale", "mean: 1e308, stddev: 1e308", scaledColumn, float},
		{"past a real", "mean: 1e39, stddev: 1", realColumn, float},
		{"below a real", "mean: -1e39, stddev: 1", realColumn, float},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			opened, err := dataset.Open(writeDataset(c, map[string]string{"manifest.yaml": normalManifest(test.parameters)}))
			c.Assert(err, qt.IsNil)

			planned, err := opened.Plan(context.Background(), nil, newFakeEngine(), scoreColumn(test.column))

			c.Assert(err, qt.ErrorIs, dataset.ErrRefused)
			c.Assert(err, qt.ErrorMatches, test.wantErr)
			c.Assert(planned, qt.IsNil)
		})
	}
}

// TestPlan_RecordsTheRowsTheServerStored loads a table the server keeps a row
// out of. The record tells the rows stored from the ones that were sent and not
// stored, and leaves the other table as it is.
func TestPlan_RecordsTheRowsTheServerStored(t *testing.T) {
	c := qt.New(t)
	engine := newFakeEngine()
	engine.discarded["public.customers"] = 1

	record, err := loadInto(c, engine, "tables:\n  - {table: customers, csv: customers.csv}\n  - {table: orders, csv: orders.csv}\n",
		map[string]string{"customers.csv": customersCSV, "orders.csv": ordersCSV}, shopShapes())

	c.Assert(err, qt.IsNil)
	c.Assert(record.Tables, qt.HasLen, 2)
	c.Assert(record.Tables[0].RowsRead, qt.Equals, 4)
	c.Assert(record.Tables[0].RowsLoaded, qt.Equals, 3)
	c.Assert(record.Tables[0].RowsNotStored, qt.Equals, 1)
	c.Assert(record.Tables[1].RowsLoaded, qt.Equals, 5)
	c.Assert(record.Tables[1].RowsNotStored, qt.Equals, 0)
}

// TestPlan_KeepsEveryRowAtAFractionOfOne samples a fraction of 1, which keeps
// every row.
func TestPlan_KeepsEveryRowAtAFractionOfOne(t *testing.T) {
	c := qt.New(t)
	var rows strings.Builder
	rows.WriteString("id,email\n")
	for i := 1; i <= 500; i++ {
		fmt.Fprintf(&rows, "%d,user%d@example.com\n", i, i)
	}

	engine, record := load(c, "tables:\n  - {table: customers, csv: c.csv, sample: {fraction: 1}}\n",
		map[string]string{"c.csv": rows.String()}, shopShapes())

	c.Assert(engine.column("public.customers", "id"), qt.HasLen, 500)
	c.Assert(record.Tables[0].Sample, qt.Equals, "fraction 1")
}

// TestPlan_ReadsAHeaderAfterAByteOrderMark loads a file that starts with a
// UTF-8 byte order mark: the mark is not part of the first column's name.
func TestPlan_ReadsAHeaderAfterAByteOrderMark(t *testing.T) {
	c := qt.New(t)

	engine, _ := load(c, "tables:\n  - {table: customers, csv: c.csv}\n",
		map[string]string{"c.csv": "\ufeffid,email\n1,a@example.com\n"}, shopShapes())

	c.Assert(engine.column("public.customers", "id"), qt.DeepEquals, []string{"1"})
}

// TestPlan_LoadsInBatchesAndAdvancesSequencesLast writes a generated table
// in batches, and advances the sequences of every table only after the last
// insert, because a sequence does not roll back with the transaction.
func TestPlan_LoadsInBatchesAndAdvancesSequencesLast(t *testing.T) {
	c := qt.New(t)
	manifest := "tables:\n  - {table: customers, csv: customers.csv}\n" +
		"  - {table: events, generate: {rows: 2500, columns: [{column: id, sequence: {}}, {column: kind, text: {length: 3}}]}}\n"
	shapes := shopShapes()
	delete(shapes, "orders")
	events := shapes["events"]
	events.ForeignKeys = nil
	shapes["events"] = events

	engine, _ := load(c, manifest, map[string]string{"customers.csv": customersCSV}, shapes)

	c.Assert(engine.calls, qt.DeepEquals, []string{
		"insert public.customers", "insert public.events", "insert public.events", "insert public.events",
		"finish", "advance public.customers", "advance public.events",
	})
	c.Assert(engine.column("public.events", "id")[2499], qt.Equals, "2500")
}

// TestPlan_LocatesARefusedInsert names the file lines, or the generated
// rows, of a statement the engine refused, and keeps the engine's reason.
func TestPlan_LocatesARefusedInsert(t *testing.T) {
	refused := &dataset.RowError{First: 1, Last: 2, Err: errors.New("the server refused it with SQLSTATE 22P02")}
	tests := []struct {
		name     string
		manifest string
		table    string
		wantErr  string
	}{
		{
			name:     "file rows",
			manifest: "tables:\n  - {table: orders, csv: orders.csv}\n",
			table:    "public.orders",
			wantErr:  `load table public.orders: orders.csv: a row between lines 3 and 4: the server refused it with SQLSTATE 22P02`,
		},
		{
			name:     "generated rows",
			manifest: "tables:\n  - {table: events, generate: {rows: 5, columns: [{column: id, sequence: {}}, {column: kind, text: {length: 3}}]}}\n",
			table:    "public.events",
			wantErr:  `load table public.events: a row among generated rows 2 to 3: the server refused it with SQLSTATE 22P02`,
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			shapes := shopShapes()
			orders := shapes["orders"]
			orders.ForeignKeys = nil
			shapes["orders"] = orders
			engine := newFakeEngine()
			engine.refuse[test.table] = refused

			record, err := loadInto(c, engine, test.manifest, map[string]string{"orders.csv": ordersCSV}, shapes)

			c.Assert(err, qt.ErrorMatches, test.wantErr)
			c.Assert(err, qt.ErrorIs, refused.Err)
			c.Assert(record.Tables, qt.HasLen, 0)
		})
	}
}

// TestPlan_NamesTheStatementOfAFailureNoRowCaused names the lines, or the
// generated rows, a statement carried when the failure was the statement's,
// such as a lock timeout, rather than a row's among them.
func TestPlan_NamesTheStatementOfAFailureNoRowCaused(t *testing.T) {
	refused := &dataset.RowError{First: 1, Last: 2, Statement: true, Err: errors.New("the server refused it with SQLSTATE 55P03")}
	tests := []struct {
		name     string
		manifest string
		table    string
		wantErr  string
	}{
		{
			name:     "file rows",
			manifest: "tables:\n  - {table: orders, csv: orders.csv}\n",
			table:    "public.orders",
			wantErr:  `load table public.orders: orders.csv: the statement carrying lines 3 to 4: the server refused it with SQLSTATE 55P03`,
		},
		{
			name:     "generated rows",
			manifest: "tables:\n  - {table: events, generate: {rows: 5, columns: [{column: id, sequence: {}}, {column: kind, text: {length: 3}}]}}\n",
			table:    "public.events",
			wantErr:  `load table public.events: the statement carrying generated rows 2 to 3: the server refused it with SQLSTATE 55P03`,
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			shapes := shopShapes()
			orders := shapes["orders"]
			orders.ForeignKeys = nil
			shapes["orders"] = orders
			engine := newFakeEngine()
			engine.refuse[test.table] = refused

			_, err := loadInto(c, engine, test.manifest, map[string]string{"orders.csv": ordersCSV}, shapes)

			c.Assert(err, qt.ErrorMatches, test.wantErr)
			c.Assert(err, qt.ErrorIs, refused.Err)
		})
	}
}

// TestPlan_LocatesTheRowAnEngineRefused names the one file line, or the one
// generated row, when the engine found the row it refused.
func TestPlan_LocatesTheRowAnEngineRefused(t *testing.T) {
	refused := &dataset.RowError{First: 2, Last: 2, Err: errors.New("the server refused it with SQLSTATE 23514")}
	tests := []struct {
		name     string
		manifest string
		table    string
		wantErr  string
	}{
		{
			name:     "a file row",
			manifest: "tables:\n  - {table: orders, csv: orders.csv}\n",
			table:    "public.orders",
			wantErr:  `load table public.orders: orders.csv line 4: the server refused it with SQLSTATE 23514`,
		},
		{
			name:     "a generated row",
			manifest: "tables:\n  - {table: events, generate: {rows: 5, columns: [{column: id, sequence: {}}, {column: kind, text: {length: 3}}]}}\n",
			table:    "public.events",
			wantErr:  `load table public.events: generated row 3: the server refused it with SQLSTATE 23514`,
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			shapes := shopShapes()
			orders := shapes["orders"]
			orders.ForeignKeys = nil
			shapes["orders"] = orders
			engine := newFakeEngine()
			engine.refuse[test.table] = refused

			_, err := loadInto(c, engine, test.manifest, map[string]string{"orders.csv": ordersCSV}, shapes)

			c.Assert(err, qt.ErrorMatches, test.wantErr)
		})
	}
}

// TestPlan_LocatesAValueTheEngineCannotRead names the file line of a value
// the engine failed on while it compared keys or checked a column, which a
// server reports with no row.
func TestPlan_LocatesAValueTheEngineCannotRead(t *testing.T) {
	tests := []struct {
		name       string
		manifest   string
		files      map[string]string
		unreadable string
		wantErr    string
	}{
		{
			name:       "a key value",
			manifest:   "tables:\n  - {table: customers, csv: c.csv}\n",
			files:      map[string]string{"c.csv": "id,email\n1,a@example.com\n2,b@example.com\nKEYSECRET,c@example.com\n"},
			unreadable: "KEYSECRET",
			wantErr:    `table public.customers: c.csv line 4: key customers_pkey: the server refused it with SQLSTATE 22P02`,
		},
		{
			name:       "a checked value",
			manifest:   "tables:\n  - {table: customers, csv: c.csv}\n",
			files:      map[string]string{"c.csv": "id,email,code\n1,a@example.com,ab\n2,b@example.com,VALSECRET\n"},
			unreadable: "VALSECRET",
			wantErr:    `table public.customers: c.csv line 3: column code: the server refused it with SQLSTATE 22P02`,
		},
		{
			name:       "a child's foreign key value",
			manifest:   "tables:\n  - {table: customers, csv: c.csv}\n  - {table: orders, csv: o.csv}\n",
			files:      map[string]string{"c.csv": customersCSV, "o.csv": "id,customer_id,amount\n10,1,5\n11,FKSECRET,6\n"},
			unreadable: "FKSECRET",
			wantErr:    `table public.orders: o.csv line 3: foreign key orders_customer_id_fkey: the server refused it with SQLSTATE 22P02`,
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			files := map[string]string{"manifest.yaml": test.manifest}
			maps.Copy(files, test.files)
			opened, err := dataset.Open(writeDataset(c, files))
			c.Assert(err, qt.IsNil)
			engine := newFakeEngine()
			engine.unreadable = test.unreadable

			plan, err := opened.Plan(context.Background(), nil, engine, shopShapes())

			c.Assert(err, qt.ErrorMatches, test.wantErr)
			c.Assert(err.Error(), qt.Not(qt.Contains), test.unreadable)
			c.Assert(plan, qt.IsNil)
		})
	}
}

// TestPlan_WritesAnIdentityColumnGeneratedAlways loads a file that names an
// identity column GENERATED ALWAYS: the engine overrides the server's
// numbering, so the loader writes the values as the file holds them.
func TestPlan_WritesAnIdentityColumnGeneratedAlways(t *testing.T) {
	c := qt.New(t)
	shapes := reshaped(func(shapes map[string]dataset.Table) {
		shapes["customers"].Columns[0].GeneratedAlways = true
	})

	engine, record := load(c, "tables:\n  - {table: customers, csv: customers.csv}\n", map[string]string{"customers.csv": customersCSV}, shapes)

	c.Assert(engine.column("public.customers", "id"), qt.DeepEquals, []string{"1", "2", "3", "4"})
	c.Assert(record.Tables[0].RowsLoaded, qt.Equals, 4)
}

// TestPlan_LeavesAnEmptyValueWithoutADefaultToTheEngine loads an empty value
// into a NOT NULL column with no default to write, as a domain that is NOT
// NULL without one gives. Leaving the column out would not help, so the plan
// refuses nothing early and the insert reaches the engine, whose server
// names the line; a column with a default is refused instead, in
// TestPlan_FailurePath.
func TestPlan_LeavesAnEmptyValueWithoutADefaultToTheEngine(t *testing.T) {
	c := qt.New(t)
	shapes := reshaped(func(shapes map[string]dataset.Table) {
		shapes["customers"].Columns[2].NotNull = true
	})

	engine, record := load(c, "tables:\n  - {table: customers, csv: c.csv}\n",
		map[string]string{"c.csv": "id,email,name\n1,a@example.com,Ada\n2,b@example.com,\n"}, shapes)

	c.Assert(engine.column("public.customers", "name"), qt.DeepEquals, []string{"Ada", "<nil>"})
	c.Assert(record.Tables[0].RowsLoaded, qt.Equals, 2)
}

// TestPlan_ComparesKeysUnderTheIndexCollation loads two emails that differ
// in case into a column whose unique index compares them case-insensitively,
// which refuses them as one key; the control without the index collation
// loads both.
func TestPlan_ComparesKeysUnderTheIndexCollation(t *testing.T) {
	csv := "id,email\n1,ada@example.com\n2,ADA@example.com\n"
	underIndex := reshaped(func(shapes map[string]dataset.Table) {
		shapes["customers"].Keys[1].Collations = []string{`"ci"`}
	})
	t.Run("the index collation", func(t *testing.T) {
		c := qt.New(t)
		c.Setenv("PTAH_DATASET_TEST_SALT", testSalt)
		opened, err := dataset.Open(writeDataset(c, map[string]string{
			"manifest.yaml": "tables:\n  - {table: customers, csv: c.csv}\n", "c.csv": csv,
		}))
		c.Assert(err, qt.IsNil)

		plan, err := opened.Plan(context.Background(), nil, newFakeEngine(), underIndex)

		c.Assert(err, qt.ErrorMatches, `table public.customers: c.csv lines 2 and 3 have the same value of key customers_email_key`)
		c.Assert(plan, qt.IsNil)
	})
	t.Run("the column collation", func(t *testing.T) {
		c := qt.New(t)

		engine, _ := load(c, "tables:\n  - {table: customers, csv: c.csv}\n", map[string]string{"c.csv": csv}, shopShapes())

		c.Assert(engine.column("public.customers", "id"), qt.DeepEquals, []string{"1", "2"})
	})
}

// TestPlan_ChecksDrawnReferenceValues draws a reference into a column
// narrower than its parent's: a parent value with four decimals would be
// stored rounded in the child's two, naming another parent, so the load is
// refused at the row that drew it.
func TestPlan_ChecksDrawnReferenceValues(t *testing.T) {
	c := qt.New(t)
	shapes := map[string]dataset.Table{
		"prices": {
			Name:    "public.prices",
			Columns: []dataset.Column{{Name: "amount", Type: "numeric(12,4)", Kind: dataset.KindNumeric, Bounded: true, Scale: 4, NotNull: true}},
			Keys:    []dataset.Key{{Name: "prices_pkey", Columns: []string{"amount"}, Primary: true}},
		},
		"sales": {
			Name: "public.sales",
			Columns: []dataset.Column{
				{Name: "id", Type: "integer", Kind: dataset.KindInteger, NotNull: true},
				{Name: "amount", Type: "numeric(10,2)", Kind: dataset.KindNumeric, Bounded: true, Scale: 2},
			},
			Keys: []dataset.Key{{Name: "sales_pkey", Columns: []string{"id"}, Primary: true}},
			ForeignKeys: []dataset.ForeignKey{
				{Name: "sales_amount_fkey", Columns: []string{"amount"}, Parent: "public.prices", ParentColumns: []string{"amount"}},
			},
		},
	}
	manifest := "tables:\n  - {table: prices, csv: prices.csv}\n" +
		"  - {table: sales, generate: {rows: 20, columns: [{column: id, sequence: {}}, {column: amount, reference: {}}]}}\n"

	_, err := loadInto(c, newFakeEngine(), manifest, map[string]string{"prices.csv": "amount\n1.2345\n1.23\n"}, shapes)

	c.Assert(err, qt.ErrorIs, dataset.ErrRefused)
	c.Assert(err, qt.ErrorMatches, `load table public.sales: generated row \d+: column amount, drawn from public.prices.amount: `+
		`type numeric\(10,2\) would store it rounded, cut or padded`)
}
