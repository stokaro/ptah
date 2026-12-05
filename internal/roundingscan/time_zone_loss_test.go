package roundingscan_test

import (
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/internal/roundingscan"
)

// No cast can prove that the source zone survives in a zone-free target.
// Reading non-NULL values also covers whole seconds and UTC offsets. A zoned
// timestamp under a date is a removed zone, and an array counts the rows that
// hold an element that is not NULL, since an empty array or one of NULLs holds
// no zone to lose.
func TestAssertion_TimeZoneLossReadsEveryNonNullValue(t *testing.T) {
	tests := []struct {
		dialect, held, declared, want string
	}{
		{"postgres", "timetz(6)", "time(6)", `SELECT CASE WHEN EXISTS (SELECT 1 FROM "events" WHERE "at" IS NOT NULL) THEN 0 ELSE 1 END`},
		{"postgres", "timestamptz", "timestamp", `SELECT CASE WHEN EXISTS (SELECT 1 FROM "events" WHERE "at" IS NOT NULL) THEN 0 ELSE 1 END`},
		{"cockroachdb", "TIMETZ", "TIME", `SELECT CASE WHEN EXISTS (SELECT 1 FROM "events" WHERE "at" IS NOT NULL) THEN 0 ELSE 1 END`},
		{"yugabytedb", "timestamptz", "timestamp", `SELECT CASE WHEN EXISTS (SELECT 1 FROM "events" WHERE "at" IS NOT NULL) THEN 0 ELSE 1 END`},
		{"sqlserver", "DATETIMEOFFSET(7)", "DATETIME2(7)", `SELECT CASE WHEN EXISTS (SELECT 1 FROM [events] WHERE [at] IS NOT NULL) THEN 0 ELSE 1 END`},
		{"postgres", "timestamptz", "date", `SELECT CASE WHEN EXISTS (SELECT 1 FROM "events" WHERE "at" IS NOT NULL) THEN 0 ELSE 1 END`},
		{"postgres", "timestamp with time zone[]", "timestamp[]",
			`SELECT CASE WHEN EXISTS (SELECT 1 FROM "events" WHERE cardinality(array_remove("at", NULL)) > 0) THEN 0 ELSE 1 END`},
		{"cockroachdb", "TIMESTAMPTZ[]", "TIMESTAMP[]",
			`SELECT CASE WHEN EXISTS (SELECT 1 FROM "events" WHERE cardinality(array_remove("at", NULL)) > 0) THEN 0 ELSE 1 END`},
	}
	for _, test := range tests {
		t.Run(test.dialect+"/"+test.held, func(t *testing.T) {
			c := qt.New(t)
			change := roundingscan.Change{Table: "events", Column: "at", HeldType: test.held, DeclaredType: test.declared, Temporal: true}
			assertion, err := roundingscan.Assertion(test.dialect, change)
			c.Assert(err, qt.IsNil)
			c.Assert(assertion, qt.Equals, test.want)
		})
	}
}
