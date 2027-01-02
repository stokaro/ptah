//go:build integration

package dbtest_test

import (
	"os"
	"path/filepath"
	"testing"

	qt "github.com/frankban/quicktest"
	"github.com/go-extras/go-kit/must"

	"ptah.run/engine/builtin"
	"ptah.run/internal/dbtarget"
	"ptah.run/migration/dbtest"
)

// billingSchema holds a column for each rule a generated row has to satisfy on
// the server: a key, a unique text, a reference, an enum, a check over two
// columns, a default and an identity.
const billingSchema = `
exec {
  sql = <<-SQL
    CREATE SCHEMA billing;
    CREATE TYPE billing.state AS ENUM ('draft', 'open', 'paid');
    CREATE TABLE billing.tenants (
      id integer PRIMARY KEY, slug varchar(20) NOT NULL UNIQUE CHECK (slug ~ '^tenant-[0-9]+$'),
      tier billing.state NOT NULL, created_at timestamptz NOT NULL DEFAULT now(), tags text[], settings jsonb);
    CREATE TABLE billing.invoices (
      id bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
      tenant_id integer NOT NULL REFERENCES billing.tenants (id),
      amount numeric(8,2) NOT NULL, issued_on date NOT NULL, due_on date NOT NULL,
      state billing.state NOT NULL DEFAULT 'draft', paid boolean NOT NULL, ratio real NOT NULL,
      doubled numeric(9,2) GENERATED ALWAYS AS (amount * 2) STORED,
      CHECK (due_on >= issued_on));
  SQL
}
`

// runAtlasCases parses an Atlas file that sits in dir and runs its schema cases.
func runAtlasCases(c *qt.C, dir, document string) *dbtest.Report {
	c.Helper()
	cases, err := dbtest.ParseAtlasTestCases([]byte(document), "s.test.hcl", dbtest.AtlasTestKindSchema, dbtest.WithAtlasTestDir(dir))
	c.Assert(err, qt.IsNil)
	report, err := dbtest.RunSchemaTest(c.Context(), dbtest.SchemaOptions{
		Runtime: must.Must(builtin.New()), DBURL: dbtarget.URL(c, dbtarget.PostgreSQL), Cases: cases, IsolateEachCase: true,
	})
	c.Assert(err, qt.IsNil)
	return report
}

// A synthetic dataset names the rows and the columns that matter. The server
// accepts every row, so each column left out got a value its constraints allow.
func TestAtlasDataset_SyntheticRowsSatisfyTheSchema(t *testing.T) {
	c := qt.New(t)
	report := runAtlasCases(c, "", `
variable "open_share" {
  default = 20
}
dataset "synthetic" "billing" {
  seed  = 3
  batch = 500
  table "billing.invoices" {
    rows = 3000
    column "due_on" {
      value = random::time(row.issued_on, "2031-12-31")
    }
    column "state" {
      value = random::int(1, 100) <= var.open_share ? "open" : "paid"
    }
    column "amount" {
      value = random::float(1, 900)
    }
  }
  table "billing.tenants" {
    rows = 50
    column "slug" {
      value = format("tenant-%d", row.index)
    }
    column "tags" {
      value = row.index % 2 == 0 ? null : "{odd}"
    }
  }
}
test "schema" "billing" {
`+billingSchema+`
  dataset {
    use = dataset.synthetic.billing
  }
  exec {
    sql    = "SELECT count(*), count(DISTINCT tenant_id) > 30, count(DISTINCT issued_on) > 100, bool_and(doubled = amount * 2), count(DISTINCT paid) FROM billing.invoices"
    output = "3000,true,true,true,2"
  }
  exec {
    sql    = "SELECT count(*) FILTER (WHERE state = 'open') BETWEEN 400 AND 800, count(*) FILTER (WHERE state = 'draft') FROM billing.invoices"
    output = "true,0"
  }
  exec {
    sql    = "SELECT count(*), count(tags), count(settings), min(id), max(id) FROM billing.tenants"
    output = "50,25,0,1,50"
  }
}`)

	c.Assert(report.Failed(), qt.IsFalse, qt.Commentf("%s", report.Text()))
	c.Assert(report.Text(), qt.Contains, "from dataset.synthetic.billing (s.test.hcl) sha256:")
}

// A rule the server alone knows fails the load at its row, and no row stays.
func TestAtlasDataset_SyntheticRowTheServerRefuses_FailurePath(t *testing.T) {
	c := qt.New(t)
	report := runAtlasCases(c, "", `
dataset "synthetic" "billing" {
  table "billing.tenants" {
    rows = 10
  }
}
test "schema" "billing" {
`+billingSchema+`
  dataset {
    use = dataset.synthetic.billing
  }
  cleanup {
    sql = "DO $$ BEGIN IF (SELECT count(*) FROM billing.tenants) <> 0 THEN RAISE EXCEPTION 'rows stayed'; END IF; END $$"
  }
}`)

	c.Assert(report.Failed(), qt.IsTrue)
	c.Assert(report.Cases[0].CleanupFailed, qt.IsFalse, qt.Commentf("%s", report.Text()))
	c.Assert(report.Cases[0].Steps[1].Detail, qt.Matches, `dataset failed, no row loaded: .*generated row 1: .*tenants_slug_check.*`)
}

// The server stores the number the file holds, and rounds nothing else than the
// expression asks for.
func TestAtlasDataset_KeepsEveryDigitOfANumber(t *testing.T) {
	c := qt.New(t)
	report := runAtlasCases(c, "", `
dataset "synthetic" "numbers" {
  table "numbers" {
    rows = 2
    column "wide" {
      value = 123456789012345678901234567890 + row.index
    }
    column "exact" {
      value = -0.12345678901234567891234567891
    }
    column "scaled" {
      value = 1.005
    }
    column "whole" {
      value = 9007199254740993
    }
    column "computed" {
      value = (row.index + 0.1) * 30
    }
    column "exponent" {
      value = 25e-7
    }
  }
}
test "schema" "numbers" {
  exec {
    sql = "CREATE TABLE numbers (id integer PRIMARY KEY, wide numeric(40,0), exact numeric, scaled numeric(6,2), whole bigint, computed integer, exponent numeric)"
  }
  dataset {
    use = dataset.synthetic.numbers
  }
  exec {
    sql    = "SELECT wide, exact, scaled, whole, computed, exponent FROM numbers ORDER BY id OFFSET 1"
    output = "123456789012345678901234567891,-0.12345678901234567891234567891,1.01,9007199254740993,33,0.0000025"
  }
}`)

	c.Assert(report.Failed(), qt.IsFalse, qt.Commentf("%s", report.Text()))
}

// A floating-point column has no decimal to keep. It gets the nearest number of its
// type, as from the same expression in SQL.
func TestAtlasDataset_RoundsToTheNearestFloat(t *testing.T) {
	c := qt.New(t)
	report := runAtlasCases(c, "", `
dataset "synthetic" "prices" {
  table "prices" {
    rows = 5
    column "price" {
      value = random::float(1, 100)
    }
    column "gross" {
      value = row.price * 1.2
    }
    column "third" {
      value = row.index / 3
    }
    column "single" {
      value = row.index / 3
    }
    column "large" {
      value = 9007199254740993
    }
  }
}
test "schema" "prices" {
  exec {
    sql = "CREATE TABLE prices (id integer PRIMARY KEY, price double precision, gross double precision, third double precision, single real, large double precision)"
  }
  dataset {
    use = dataset.synthetic.prices
  }
  exec {
    sql    = "SELECT bool_and(abs(gross - price * 1.2) < 1e-12), bool_and(third = (id - 1) / 3.0::float8), bool_and(single = ((id - 1) / 3.0::float8)::real), max(large) = 9007199254740993::float8 FROM prices"
    output = "true,true,true,true"
  }
}`)

	c.Assert(report.Failed(), qt.IsFalse, qt.Commentf("%s", report.Text()))
}

// The nearest number of the type would be infinity or zero, which is no number the
// file holds.
func TestAtlasDataset_ANumberOutsideTheRangeOfAFloat_FailurePath(t *testing.T) {
	for _, tt := range []struct{ name, kind, value string }{
		{"above real", "real", "1e40"},
		{"below real", "real", "1e-50"},
		{"above double", "double precision", "-1e400"},
	} {
		t.Run(tt.name, func(t *testing.T) {
			c := qt.New(t)
			report := runAtlasCases(c, "", `
dataset "synthetic" "items" {
  table "items" {
    rows = 1
    column "x" {
      value = `+tt.value+`
    }
  }
}
test "schema" "items" {
  exec {
    sql = "CREATE TABLE items (id integer PRIMARY KEY, x `+tt.kind+`)"
  }
  dataset {
    use = dataset.synthetic.items
  }
}`)

			c.Assert(report.Failed(), qt.IsTrue)
			c.Assert(report.Cases[0].Steps[1].Detail, qt.Matches, `dataset failed, no row loaded: .*generated row 1: column x: the server refused it with SQLSTATE 22003`)
		})
	}
}

// A directory of fixtures is shared by tests of several versions. What the
// database does not have is left out, and the report names a file and a column
// that loaded nowhere.
func TestAtlasDataset_LoadsADirectoryOfCSVFiles(t *testing.T) {
	c := qt.New(t)
	dir := c.TempDir()
	for name, body := range map[string]string{
		"fixtures/billing.tenants.csv": "id,slug,tier,settings,tags,plan\n" +
			"1,tenant-1,paid,\"{\"\"a\"\": 1}\",,gold\n2,tenant-2,open,\\N,{x},silver\n",
		"fixtures/old/app.billing.invoices.csv": "tenant_id,amount,issued_on,due_on,paid,ratio,doubled\n2,10.50,2026-01-01,2026-02-01,t,0.5,999\n",
		"fixtures/billing.coupons.csv":          "id\n1\n",
		"fixtures/billing.audit.csv":            "not,loaded\n",
	} {
		path := filepath.Join(dir, filepath.FromSlash(name))
		c.Assert(os.MkdirAll(filepath.Dir(path), 0o700), qt.IsNil)
		c.Assert(os.WriteFile(path, []byte(body), 0o600), qt.IsNil)
	}

	report := runAtlasCases(c, dir, `
dataset "csv" "fixtures" {
  src     = "fixtures"
  include = ["billing.*"]
  exclude = ["*.audit"]
}
test "schema" "fixtures" {
`+billingSchema+`
  dataset {
    use = dataset.csv.fixtures
  }
  exec {
    sql    = "SELECT t.slug, t.tags, t.settings IS NULL, i.doubled, i.paid FROM billing.invoices i JOIN billing.tenants t ON t.id = i.tenant_id"
    output = "tenant-2,{x},true,21.00,true"
  }
  exec {
    sql    = "SELECT count(*), count(tags), count(settings) FROM billing.tenants"
    output = "2,1,1"
  }
}`)

	c.Assert(report.Failed(), qt.IsFalse, qt.Commentf("%s", report.Text()))
	detail := report.Cases[0].Steps[1].Detail
	c.Assert(detail, qt.Contains, "skipped billing.coupons.csv, which names no table of the database")
	// The computed column doubled is in the file too, and is no mistake.
	c.Assert(detail, qt.Contains, "skipped column(s) plan of billing.tenants.csv, which billing.tenants does not have")
	c.Assert(detail, qt.Not(qt.Contains), "doubled")
}

// Two parallel cases load one dataset at the same time. An expression keeps
// state while it draws, and that state belongs to one load.
func TestAtlasDataset_ParallelCasesLoadOneDataset(t *testing.T) {
	c := qt.New(t)
	report := runAtlasCases(c, "", `
dataset "synthetic" "items" {
  table "items" {
    rows = 20000
    column "label" {
      value = format("%d-%d", row.index, random::int(1, 1000000))
    }
  }
}
test "schema" "load" {
  for_each = [1, 2, 3, 4]
  parallel = true
  exec {
    sql = "CREATE TABLE items (id integer PRIMARY KEY, label text NOT NULL)"
  }
  dataset {
    use = dataset.synthetic.items
  }
  exec {
    sql    = "SELECT md5(string_agg(label, ',' ORDER BY id)) FROM items"
    output = "DIGEST"
  }
}`)

	// The expected digest is unknown, so each case reports the one it found.
	// Equal digests say that the loads drew the same values side by side.
	details := make(map[string]bool)
	for _, result := range report.Cases {
		details[result.Steps[2].Detail] = true
	}
	c.Assert(report.Cases, qt.HasLen, 4)
	c.Assert(details, qt.HasLen, 1, qt.Commentf("%s", report.Text()))
}
