package reservedstorage_test

import (
	"testing"

	qt "github.com/frankban/quicktest"
	"github.com/go-extras/go-kit/must"

	"ptah.run/catalog"
	"ptah.run/core/schemaext"
	"ptah.run/feature/pgextension"
	"ptah.run/internal/reservedstorage"
)

// lockedRead is a read in which a provider reserved ptah_locks for its lock,
// and recorded there that no extension can be, beside a subject at an
// ordinary name the read could not represent.
func lockedRead(c *qt.C) *catalog.Database {
	c.Helper()
	subjects := []schemaext.SubjectCoverage{
		{Kind: pgextension.ExtensionKind, Subject: pgextension.Ref("ptah_locks"),
			Knowledge: schemaext.Knowledge{State: schemaext.Unrepresentable, Reason: "Name is occupied by provider-owned operational storage"}},
		{Kind: pgextension.ExtensionKind, Subject: pgextension.Ref("legacy"),
			Knowledge: schemaext.Knowledge{State: schemaext.Unrepresentable, Reason: "the read cannot represent it"}},
	}
	return &catalog.Database{
		Tables:          []catalog.Table{{Name: "items"}},
		FeatureCoverage: must.Must(pgextension.Coverage(schemaext.Observed, schemaext.Knowledge{State: schemaext.Complete}, subjects)),
		ReservedNames:   []catalog.ReservedName{{ProviderID: "example.org/fixture", Engine: "postgres", Purpose: "lock", Identity: pgextension.Ref("ptah_locks")}},
	}
}

// subjectNames lists the names coverage records knowledge at.
func subjectNames(coverage schemaext.Coverage) []string {
	var names []string
	for _, subject := range coverage.SubjectRecords() {
		names = append(names, subject.Subject.Name.Source)
	}
	return names
}

func TestWithout_HappyPath(t *testing.T) {
	t.Run("the reservation and what the read records at it go", func(t *testing.T) {
		c := qt.New(t)
		read := lockedRead(c)

		got, err := reservedstorage.Without(read)

		c.Assert(err, qt.IsNil)
		c.Assert(got.ReservedNames, qt.IsNil)
		c.Assert(subjectNames(got.FeatureCoverage), qt.DeepEquals, []string{"legacy"})
		c.Assert(got.FeatureCoverage.KindRecords(), qt.HasLen, 1)
		c.Assert(got.Tables, qt.DeepEquals, []catalog.Table{{Name: "items"}})
		// The caller's read is unchanged.
		c.Assert(read.ReservedNames, qt.HasLen, 1)
		c.Assert(subjectNames(read.FeatureCoverage), qt.DeepEquals, []string{"legacy", "ptah_locks"})
	})
	t.Run("a read with no reservation keeps every subject", func(t *testing.T) {
		c := qt.New(t)
		read := lockedRead(c)
		read.ReservedNames = nil

		got, err := reservedstorage.Without(read)

		c.Assert(err, qt.IsNil)
		c.Assert(subjectNames(got.FeatureCoverage), qt.DeepEquals, []string{"legacy", "ptah_locks"})
	})
	t.Run("no read", func(t *testing.T) {
		c := qt.New(t)

		got, err := reservedstorage.Without(nil)

		c.Assert(err, qt.IsNil)
		c.Assert(got, qt.IsNil)
	})
}

// Only the names the list reserves go: reserving legacy takes the subject
// there and keeps the one at ptah_locks, which this list does not reserve.
func TestWithoutSubjects_HappyPath(t *testing.T) {
	c := qt.New(t)
	read := lockedRead(c)
	reserved := []catalog.ReservedName{{ProviderID: "example.org/fixture", Engine: "postgres", Purpose: "lock",
		Identity: pgextension.Ref("legacy")}}

	got, err := reservedstorage.WithoutSubjects(read.FeatureCoverage, reserved)

	c.Assert(err, qt.IsNil)
	c.Assert(subjectNames(got), qt.DeepEquals, []string{"ptah_locks"})
}
