package storedbody_test

import (
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/internal/storedbody"
)

func TestRewrite_HappyPath(t *testing.T) {
	names := storedbody.Names{
		Relations: map[string]string{
			"2675": "public.s",
			"2680": `public."it's"`,
			"2690": "",
		},
		Constants: map[string]string{
			`b'@':::@100212`:    "'a'::public.mood",
			`b'\x80':::@100212`: `'it''s'::public."Odd mood"`,
			`b'\'':::@100212`:   "'q'::public.mood",
			`b'@':::@100300`:    "",
		},
	}
	tests := []struct {
		name     string
		body     string
		database string
		want     string
	}{
		{
			name:     "the database qualifier of a relation comes off",
			body:     "BEGIN\nINSERT INTO db.public.p VALUES (1);\nEND;",
			database: "db",
			want:     "BEGIN\nINSERT INTO public.p VALUES (1);\nEND;",
		},
		{
			name:     "quoted names keep their quotes",
			body:     `SELECT count(*)::INT8 FROM "my db".public."Odd t";`,
			database: "my db",
			want:     `SELECT count(*)::INT8 FROM public."Odd t";`,
		},
		{
			name:     "every qualifier of the database comes off",
			body:     "SELECT a.id FROM db.public.a JOIN db.app.b ON a.id = b.id;",
			database: "db",
			want:     "SELECT a.id FROM public.a JOIN app.b ON a.id = b.id;",
		},
		{
			name:     "another database stays",
			body:     "SELECT count(*) FROM other.public.p;",
			database: "db",
			want:     "SELECT count(*) FROM other.public.p;",
		},
		{
			name:     "a name of two parts stays",
			body:     "SELECT count(*) FROM db.p;",
			database: "db",
			want:     "SELECT count(*) FROM db.p;",
		},
		{
			name:     "a name of four parts stays",
			body:     "SELECT db.public.p.id FROM p;",
			database: "db",
			want:     "SELECT db.public.p.id FROM p;",
		},
		{
			name:     "a name inside a longer path stays",
			body:     "SELECT x.db.public.p FROM x;",
			database: "db",
			want:     "SELECT x.db.public.p FROM x;",
		},
		{
			name:     "a string and a comment stay",
			body:     "SELECT 'db.public.p' -- db.public.p\n;",
			database: "db",
			want:     "SELECT 'db.public.p' -- db.public.p\n;",
		},
		{
			name:     "no database leaves every qualifier",
			body:     "INSERT INTO db.public.p VALUES (1);",
			database: "",
			want:     "INSERT INTO db.public.p VALUES (1);",
		},
		{
			name:     "an OID under a type annotation becomes a cast of its relation",
			body:     "SELECT nextval(2675:::REGCLASS);",
			database: "db",
			want:     "SELECT nextval('public.s'::REGCLASS);",
		},
		{
			name:     "an OID under a cast becomes a cast of its relation",
			body:     "SELECT nextval(2675::regclass);",
			database: "db",
			want:     "SELECT nextval('public.s'::regclass);",
		},
		{
			name:     "a quote in a relation name is doubled",
			body:     "SELECT nextval(2680:::REGCLASS);",
			database: "db",
			want:     `SELECT nextval('public."it''s"'::REGCLASS);`,
		},
		{
			name:     "an OID no relation has stays",
			body:     "SELECT nextval(2690:::REGCLASS), nextval(9999:::REGCLASS);",
			database: "db",
			want:     "SELECT nextval(2690:::REGCLASS), nextval(9999:::REGCLASS);",
		},
		{
			name:     "a number cast to another type stays",
			body:     "SELECT 2675:::INT8, 2675 + 1;",
			database: "db",
			want:     "SELECT 2675:::INT8, 2675 + 1;",
		},
		{
			name:     "both rewrites apply in one body",
			body:     "INSERT INTO db.public.t VALUES (nextval(2675:::REGCLASS));",
			database: "db",
			want:     "INSERT INTO public.t VALUES (nextval('public.s'::REGCLASS));",
		},
		{
			name:     "a view body loses the qualifier of its database",
			body:     "SELECT id FROM db.public.p WHERE id > 0;",
			database: "db",
			want:     "SELECT id FROM public.p WHERE id > 0;",
		},
		{
			name:     "an enum constant becomes its label cast to its type",
			body:     "SELECT b'@':::@100212;",
			database: "db",
			want:     "SELECT 'a'::public.mood;",
		},
		{
			name:     "a constant's label and type keep their quotes",
			body:     `SELECT b'\x80':::@100212 AS m;`,
			database: "db",
			want:     `SELECT 'it''s'::public."Odd mood" AS m;`,
		},
		{
			name:     "a stored constant holding a quote is read through its escape",
			body:     `SELECT b'\'':::@100212 FROM db.public.p;`,
			database: "db",
			want:     "SELECT 'q'::public.mood FROM public.p;",
		},
		{
			name:     "a constant of a type that is no enum stays",
			body:     "SELECT b'@':::@100300, b'@':::@100400;",
			database: "db",
			want:     "SELECT b'@':::@100300, b'@':::@100400;",
		},
		{
			name:     "a byte string without a type annotation stays",
			body:     "SELECT b'@', b'@':::BYTES;",
			database: "db",
			want:     "SELECT b'@', b'@':::BYTES;",
		},
		{
			name:     "a byte string holding a quote ends where the server ends it",
			body:     `SELECT b'it\'s db.public.p' FROM db.public.p;`,
			database: "db",
			want:     `SELECT b'it\'s db.public.p' FROM public.p;`,
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			c.Assert(storedbody.Rewrite(test.body, "cockroachdb", test.database, names), qt.Equals, test.want)
		})
	}
}

// TestFor_HappyPath reads a dialect whose server stores a routine or view body
// as written: the nil Localizer For returns leaves a body as it is, and asks the
// connection nothing, which is why a nil one serves.
func TestFor_HappyPath(t *testing.T) {
	for _, dialect := range []string{"postgres", "yugabytedb"} {
		t.Run(dialect, func(t *testing.T) {
			c := qt.New(t)
			localizer := storedbody.For(nil, dialect)
			c.Assert(localizer, qt.IsNil)
			body, err := localizer.Localize(c.Context(), "INSERT INTO db.public.p VALUES (nextval(2675:::REGCLASS));")
			c.Assert(err, qt.IsNil)
			c.Assert(body, qt.Equals, "INSERT INTO db.public.p VALUES (nextval(2675:::REGCLASS));")
		})
	}
}
