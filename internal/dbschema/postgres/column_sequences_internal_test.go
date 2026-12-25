package postgres

// White-box testing required: readColumnSequences and defaultSequence settle,
// from pg_depend's links and what pg_get_serial_sequence reported, which
// sequence a column owns and draws from. Nothing exported shows that apart
// from a whole schema read, which a fake server would have to answer statement
// by statement, and the CockroachDB fallback is reached only on a server whose
// catalog records no link from a default.

import (
	"database/sql/driver"
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/catalog"
	"ptah.run/core/platform"
	"ptah.run/core/platform/capability"
	"ptah.run/internal/dbschema/dbtest"
)

func TestDefaultSequence_HappyPath(t *testing.T) {
	tests := []struct {
		name     string
		linked   []sequenceRef
		reported string
		want     sequenceRef
	}{
		{
			name:     "the one sequence pg_depend links",
			linked:   []sequenceRef{{schema: "public", name: "pub_seq"}},
			reported: "app.app_seq",
			want:     sequenceRef{schema: "public", name: "pub_seq"},
		},
		{
			name:     "no link, as on CockroachDB: what pg_get_serial_sequence reported",
			reported: "public.t_owner_id_seq",
			want:     sequenceRef{schema: "public", name: "t_owner_id_seq"},
		},
		{
			name:     "a reported name quoted as quote_ident quotes it",
			reported: `"App"."Seq"`,
			want:     sequenceRef{schema: "App", name: "Seq"},
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)

			got, ok := defaultSequence(test.linked, test.reported)

			c.Assert(ok, qt.IsTrue)
			c.Assert(got, qt.Equals, test.want)
		})
	}
}

func TestDefaultSequence_FailurePath(t *testing.T) {
	tests := []struct {
		name     string
		linked   []sequenceRef
		reported string
	}{
		{
			name:     "a default linked to two sequences",
			linked:   []sequenceRef{{schema: "public", name: "a_seq"}, {schema: "public", name: "b_seq"}},
			reported: "public.a_seq",
		},
		{name: "no link and an unqualified report", reported: "t_owner_id_seq"},
		{name: "no link and no report"},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)

			got, ok := defaultSequence(test.linked, test.reported)

			c.Assert(ok, qt.IsFalse)
			c.Assert(got, qt.Equals, sequenceRef{})
		})
	}
}

// columnSequenceRows answers columnSequencesQuery with rows, each a kind
// ('draws' or 'owns'), a table, a column, the sequence's schema and name, and the
// type of an owned one.
func columnSequenceRows(rows ...[]driver.Value) dbtest.QueryHandler {
	return func(string, []driver.NamedValue) (dbtest.QueryResult, error) {
		return dbtest.QueryResult{Columns: []string{"kind", "table_name", "column_name", "sequence_schema", "sequence_name", "sequence_type"}, Rows: rows}, nil
	}
}

// borrowedSequenceColumns are t_owner, whose serial id owns t_owner_id_seq,
// and t_borrow, whose id draws from it. pg_get_serial_sequence reports the
// sequence for both columns, as CockroachDB v26.4.1 does for a column that
// draws from a sequence it does not own.
func borrowedSequenceColumns() map[string][]catalog.Column {
	return map[string][]catalog.Column{
		"t_owner":  {{Name: "id", ColumnDefault: new("nextval('t_owner_id_seq'::REGCLASS)"), OwnedSequence: "t_owner_id_seq", IsAutoIncrement: true}},
		"t_borrow": {{Name: "id", ColumnDefault: new("nextval('t_owner_id_seq'::REGCLASS)"), OwnedSequence: "t_owner_id_seq", IsAutoIncrement: true}},
	}
}

var borrowedSequenceReported = map[columnKey]string{
	{table: "t_owner", column: "id"}:  "public.t_owner_id_seq",
	{table: "t_borrow", column: "id"}: "public.t_owner_id_seq",
}

// A column whose sequence the catalog does not link to it as its owner stops
// owning it, and both columns name the sequence their default draws from.
func TestReadColumnSequences_ClearsAnOwnerTheCatalogDoesNotLink(t *testing.T) {
	c := qt.New(t)
	db := dbtest.Open(t, columnSequenceRows(
		[]driver.Value{"owns", "t_owner", "id", "public", "t_owner_id_seq", ""},
		[]driver.Value{"draws", "t_owner", "id", "public", "t_owner_id_seq", ""},
		[]driver.Value{"draws", "t_borrow", "id", "public", "t_owner_id_seq", ""},
	))
	reader := &Reader{db: db.SQL, dialect: platform.Postgres, schema: "public", caps: capability.Postgres18()}
	columns := borrowedSequenceColumns()

	c.Assert(reader.readColumnSequences(t.Context(), "public", columns, borrowedSequenceReported), qt.IsNil)

	c.Assert(columns["t_owner"][0].OwnedSequence, qt.Equals, "t_owner_id_seq")
	c.Assert(columns["t_owner"][0].IsAutoIncrement, qt.IsTrue)
	c.Assert(columns["t_borrow"][0].OwnedSequence, qt.Equals, "")
	c.Assert(columns["t_borrow"][0].IsAutoIncrement, qt.IsFalse)
	c.Assert(columns["t_borrow"][0].DefaultSequence, qt.Equals, "t_owner_id_seq")
	c.Assert(columns["t_borrow"][0].DefaultSequenceSchema, qt.Equals, "")
	c.Assert(db.QueryCount(), qt.Equals, 1)
}

// CockroachDB links a sequence to its owner but no default to a sequence, so
// the sequence a default draws from is the one pg_get_serial_sequence
// reported, named in another schema where it is in one.
func TestReadColumnSequences_FallsBackToTheReportedSequence(t *testing.T) {
	c := qt.New(t)
	db := dbtest.Open(t, columnSequenceRows(
		[]driver.Value{"owns", "t_owner", "id", "app", "t_owner_id_seq", ""},
	))
	reader := &Reader{db: db.SQL, dialect: platform.CockroachDB, schema: "public", caps: capability.CockroachDB26()}
	columns := map[string][]catalog.Column{
		"t_borrow": {{Name: "id", ColumnDefault: new("nextval('app.t_owner_id_seq'::REGCLASS)"), OwnedSequence: "t_owner_id_seq"}},
	}
	reported := map[columnKey]string{{table: "t_borrow", column: "id"}: "app.t_owner_id_seq"}

	c.Assert(reader.readColumnSequences(t.Context(), "public", columns, reported), qt.IsNil)

	c.Assert(columns["t_borrow"][0].OwnedSequence, qt.Equals, "")
	c.Assert(columns["t_borrow"][0].DefaultSequenceSchema, qt.Equals, "app")
	c.Assert(columns["t_borrow"][0].DefaultSequence, qt.Equals, "t_owner_id_seq")
}

// A default linked to two sequences names neither.
func TestReadColumnSequences_LeavesADefaultOfTwoSequencesUnnamed(t *testing.T) {
	c := qt.New(t)
	db := dbtest.Open(t, columnSequenceRows(
		[]driver.Value{"draws", "t_mix", "id", "public", "a_seq", ""},
		[]driver.Value{"draws", "t_mix", "id", "public", "b_seq", ""},
	))
	reader := &Reader{db: db.SQL, dialect: platform.Postgres, schema: "public", caps: capability.Postgres18()}
	columns := map[string][]catalog.Column{
		"t_mix": {{Name: "id", ColumnDefault: new("nextval('a_seq'::regclass) + nextval('b_seq'::regclass)")}},
	}

	c.Assert(reader.readColumnSequences(t.Context(), "public", columns, make(map[columnKey]string)), qt.IsNil)

	c.Assert(columns["t_mix"][0].DefaultSequence, qt.Equals, "")
	c.Assert(columns["t_mix"][0].DefaultSequenceSchema, qt.Equals, "")
}

// A catalog without pg_depend is not asked, and keeps what the column read
// reported: the owner stays, and the default draws from the reported sequence.
func TestReadColumnSequences_KeepsTheOwnerWithoutCatalogLinks(t *testing.T) {
	c := qt.New(t)
	db := dbtest.Open(t, columnSequenceRows())
	reader := &Reader{
		db: db.SQL, dialect: platform.Postgres, schema: "public",
		caps: capability.Postgres18().With(capability.CatalogDependencies, false),
	}
	columns := borrowedSequenceColumns()

	c.Assert(reader.readColumnSequences(t.Context(), "public", columns, borrowedSequenceReported), qt.IsNil)

	c.Assert(columns["t_borrow"][0].OwnedSequence, qt.Equals, "t_owner_id_seq")
	c.Assert(columns["t_borrow"][0].IsAutoIncrement, qt.IsTrue)
	c.Assert(columns["t_borrow"][0].DefaultSequence, qt.Equals, "t_owner_id_seq")
	c.Assert(db.QueryCount(), qt.Equals, 0)
}

// A serial column whose sequence has another type than its own names that type,
// and one whose sequence has the column's own type names none. The server keeps
// the sequence of an identity column at the column's type, so nothing is named
// there either.
func TestReadColumnSequences_NamesADifferingSequenceType(t *testing.T) {
	tests := []struct {
		name         string
		column       catalog.Column
		sequenceType string
		want         string
	}{
		{name: "a bigint column over an integer sequence", column: catalog.Column{DataType: "bigint"}, sequenceType: "integer", want: "integer"},
		{name: "an integer column over a bigint sequence", column: catalog.Column{DataType: "integer"}, sequenceType: "bigint", want: "bigint"},
		{name: "one type for both", column: catalog.Column{DataType: "bigint"}, sequenceType: "bigint"},
		{name: "an identity column", column: catalog.Column{DataType: "bigint", IdentityGeneration: "ALWAYS"}, sequenceType: "integer"},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			db := dbtest.Open(t, columnSequenceRows([]driver.Value{"owns", "t", "id", "public", "t_id_seq", test.sequenceType}))
			reader := &Reader{db: db.SQL, dialect: platform.Postgres, schema: "public", caps: capability.Postgres18()}
			test.column.Name, test.column.OwnedSequence = "id", "t_id_seq"
			columns := map[string][]catalog.Column{"t": {test.column}}

			reported := map[columnKey]string{{table: "t", column: "id"}: "public.t_id_seq"}

			c.Assert(reader.readColumnSequences(t.Context(), "public", columns, reported), qt.IsNil)

			c.Assert(columns["t"][0].OwnedSequence, qt.Equals, "t_id_seq")
			c.Assert(columns["t"][0].OwnedSequenceType, qt.Equals, test.want)
		})
	}
}

// Only a dialect whose descriptor says so has the sequence's type read.
func TestOwnedSequenceTypeExpr(t *testing.T) {
	tests := []struct {
		dialect string
		want    string
	}{
		{dialect: platform.Postgres, want: "COALESCE((SELECT format_type(q.seqtypid, NULL) FROM pg_sequence q WHERE q.seqrelid = s.oid), '')"},
		{dialect: platform.CockroachDB, want: "''"},
		{dialect: platform.YugabyteDB, want: "''"},
	}
	for _, test := range tests {
		t.Run(test.dialect, func(t *testing.T) {
			c := qt.New(t)

			c.Assert((&Reader{dialect: test.dialect}).ownedSequenceTypeExpr(), qt.Equals, test.want)
		})
	}
}

// A sequence described on its own leaves its column with no owned sequence, and
// so with no type for one.
func TestKeepColumnSequencesOnly_ClearsTheSequenceType(t *testing.T) {
	c := qt.New(t)
	tables := []catalog.Table{{
		Name: "t", Schema: "public",
		Columns: []catalog.Column{{Name: "id", OwnedSequence: "t_id_seq", OwnedSequenceType: "integer", IsAutoIncrement: true}},
	}}

	keepColumnSequencesOnly(tables, []catalog.Sequence{{Name: "t_id_seq", Schema: "public"}})

	c.Assert(tables[0].Columns[0], qt.DeepEquals, catalog.Column{Name: "id"})
}
