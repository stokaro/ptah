package embedguard_test

import (
	"slices"
	"strings"
	"sync"
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/internal/embedguard"
)

// fieldReading is one typed reading of the module, shared by the tests that ask
// it about the whole tree.
var fieldReading = sync.OnceValues(func() (*embedguard.FieldReading, error) {
	return embedguard.ReadFields(moduleRoot)
})

// TestUnsetFields_TheInferenceVerticalSetsEveryFieldItReads is the gate.
//
// A finding has the two causes a finding of Scan has: the field is dead and
// should go with the check that reads it, or its source is missing and something
// should set it.
func TestUnsetFields_TheInferenceVerticalSetsEveryFieldItReads(t *testing.T) {
	c := qt.New(t)
	reading, err := fieldReading()
	c.Assert(err, qt.IsNil)

	for _, finding := range reading.Unset(embedguard.ExemptFields) {
		c.Assert(finding.Name, qt.Equals, "",
			qt.Commentf("%s:%d declares %s, product code reads it and nothing but a test sets it. "+
				"Either set it, delete it, or name it in embedguard.ExemptFields with the reason",
				finding.File, finding.Line, finding.Name))
	}
}

// TestReadFields_FindsSomethingToRead holds the corpus above a floor. A reading
// of the wrong directory reports nothing and looks like a clean tree.
func TestReadFields_FindsSomethingToRead(t *testing.T) {
	c := qt.New(t)
	reading, err := fieldReading()
	c.Assert(err, qt.IsNil)

	c.Assert(len(reading.Declared()) > 500, qt.IsTrue,
		qt.Commentf("only %d struct fields under internal/embed...", len(reading.Declared())))
}

// TestExemptFields_EveryEntryHidesAFinding refuses an exemption that covers
// nothing, and one without a reason.
func TestExemptFields_EveryEntryHidesAFinding(t *testing.T) {
	reading, err := fieldReading()
	qt.New(t).Assert(err, qt.IsNil)
	findings := reading.Unset(nil)
	for name, reason := range embedguard.ExemptFields {
		t.Run(name, func(t *testing.T) {
			c := qt.New(t)
			c.Assert(len(reason) > 30, qt.IsTrue, qt.Commentf("%q is not a reason", reason))
			c.Assert(slices.ContainsFunc(findings, func(finding embedguard.Finding) bool {
				return strings.HasPrefix("embedcatchup."+finding.Name+".", name+".")
			}), qt.IsTrue, qt.Commentf("no finding is hidden by %s", name))
		})
	}
}

// fieldFixture declares one struct whose fields are each used in one way. The
// name of a field says how, and the fields named Unset... are the findings.
const fieldFixture = `package embedfixture

import "sync"

type Limits struct {
	UnsetRead     int
	UnsetCompared int
	Keyed         int
	Assigned      int
	Counted       int
	Scanned       int
	Ranged        int
	Guard         sync.Mutex
	Nested        Inner
	Never         int
}

type Inner struct{ Value, UnsetValue int }

type Positional struct{ First, Second int }

type Decoded struct {
	Name  string
	Items []Item
}

type Item struct{ Label string }

type Converted struct{ Size int }

type Embedding struct{ Base }

type Base struct{ Promoted, UnsetPromoted int }

func New(rows int) Limits { return Limits{Keyed: rows} }

func (l *Limits) Use(rows []int) bool {
	l.Guard.Lock()
	defer l.Guard.Unlock()
	l.Assigned = len(rows)
	l.Counted++
	scan(&l.Scanned)
	for l.Ranged = range rows {
	}
	l.Nested.Value = 1
	if l.UnsetCompared > 0 && l.UnsetCompared < len(rows) {
		return false
	}
	return l.UnsetRead+l.Keyed+l.Assigned+l.Counted+l.Scanned+l.Ranged+l.Nested.Value+l.Nested.UnsetValue > 0
}

func scan(target *int) { *target = 1 }
`

// fieldCaller uses the fixture from a package outside the vertical.
const fieldCaller = `package caller

import (
	"encoding/json"

	"example.invalid/guarded/internal/embedfixture"
)

type size struct{ Size int }

func Use(data []byte) int {
	positional := embedfixture.Positional{1, 2}
	var decoded embedfixture.Decoded
	_ = json.Unmarshal(data, &decoded)
	converted := embedfixture.Converted(size{Size: 1})
	var embedding embedfixture.Embedding
	embedding.Promoted = 1
	return positional.First + positional.Second + len(decoded.Name) + len(decoded.Items[0].Label) +
		converted.Size + embedding.Promoted + embedding.UnsetPromoted
}
`

// TestUnsetFields_ReportsOnlyAFieldNothingSets runs every way to set a field
// beside the fields that are only read. A test that sets a field does not count,
// and neither does a field that nothing reads.
func TestUnsetFields_ReportsOnlyAFieldNothingSets(t *testing.T) {
	c := qt.New(t)
	repository, _ := moduleWithLinkedWorktree(c)
	writeSource(c, repository, "internal/embedfixture/limits.go", fieldFixture)
	writeSource(c, repository, "internal/caller/fields.go", fieldCaller)
	writeSource(c, repository, "internal/embedfixture/limits_test.go",
		"package embedfixture\n\nvar limits = Limits{UnsetRead: 1, UnsetCompared: 2}\n")

	findings, err := embedguard.UnsetFields(repository)

	c.Assert(err, qt.IsNil)
	c.Assert(findingNames(findings), qt.DeepEquals, []string{
		"Base.UnsetPromoted", "Inner.UnsetValue", "Limits.UnsetCompared", "Limits.UnsetRead",
	})
	c.Assert(findings[3].File, qt.Equals, "internal/embedfixture/limits.go")
	c.Assert(findings[3].Line, qt.Equals, 6)
}

func TestUnsetFields_FailurePath(t *testing.T) {
	c := qt.New(t)
	repository, _ := moduleWithLinkedWorktree(c)
	writeSource(c, repository, "internal/embedfixture/broken.go", "package embedfixture\n\nvar size int = missing\n")

	findings, err := embedguard.UnsetFields(repository)

	c.Assert(err, qt.ErrorMatches, `(?s)load example\.invalid/guarded/internal/embedfixture: .*undefined: missing.*`)
	c.Assert(findings, qt.IsNil)
}
