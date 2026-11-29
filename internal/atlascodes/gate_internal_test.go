package atlascodes

// White-box testing required: the shipped tables agree, so the exported gate
// can never show a row that claims a rule no identity maps to its code. These
// tests hand the table check doctored tables to watch each direction fire.

import (
	"slices"
	"testing"

	qt "github.com/frankban/quicktest"
)

var gateRegistered = []string{"a/printed", "b/elsewhere", "c/unmapped"}

var gateIdentities = []Identity{
	{Name: "a/printed", Analyzer: AnalyzerPtah, Code: "AA101"},
	{Name: "b/elsewhere", Analyzer: AnalyzerPtah, Code: "BB101"},
}

func TestValidateTables_HappyPath(t *testing.T) {
	c := qt.New(t)
	checks := []Check{
		{Code: "AA101", PtahRules: []string{"a/printed"}, Status: StatusCovered},
		{Code: "BB101", PtahRules: []string{"b/elsewhere"}, Status: StatusCovered},
		{Code: "CC101", RelatedRules: []string{"b/elsewhere", "c/unmapped"}, Status: StatusCovered},
	}

	c.Assert(validateTables(gateRegistered, gateIdentities, checks), qt.HasLen, 0)
}

func TestValidateTables_FailurePath(t *testing.T) {
	base := []Check{
		{Code: "AA101", PtahRules: []string{"a/printed"}, Status: StatusCovered},
		{Code: "BB101", PtahRules: []string{"b/elsewhere"}, Status: StatusCovered},
	}
	rows := []struct {
		name  string
		extra Check
		want  string
	}{
		{
			name:  "a row claims a rule no identity maps at all",
			extra: Check{Code: "CC101", PtahRules: []string{"c/unmapped"}, Status: StatusCovered},
			want: "Atlas check CC101 claims Ptah rule c/unmapped, but no identity maps c/unmapped to CC101; " +
				"name it in RelatedRules if it reports the hazard under another identifier",
		},
		{
			name:  "a row claims a rule printed under another code",
			extra: Check{Code: "CC101", PtahRules: []string{"b/elsewhere"}, Status: StatusCovered},
			want: "Atlas check CC101 claims Ptah rule b/elsewhere, but no identity maps b/elsewhere to CC101; " +
				"name it in RelatedRules if it reports the hazard under another identifier",
		},
		{
			name:  "a row names as related a rule printed under its code",
			extra: Check{Code: "AA101", RelatedRules: []string{"a/printed"}, Status: StatusCovered},
			want:  "Atlas check AA101 names Ptah rule a/printed as related, but an identity maps it to AA101; claim it in PtahRules",
		},
		{
			name:  "an absent row names a related rule",
			extra: Check{Code: "CC101", RelatedRules: []string{"c/unmapped"}, Status: StatusAbsent},
			want:  "Atlas check CC101 is marked not implemented yet names Ptah rules",
		},
	}
	for _, row := range rows {
		t.Run(row.name, func(t *testing.T) {
			c := qt.New(t)
			checks := append(slices.Clone(base), row.extra)

			c.Assert(validateTables(gateRegistered, gateIdentities, checks), qt.Contains, row.want)
		})
	}
}
