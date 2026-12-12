package builtin_test

import (
	"strings"
	"testing"

	qt "github.com/frankban/quicktest"
	"github.com/go-extras/go-kit/must"

	"ptah.run/core/schemaext"
	"ptah.run/core/schemamodel"
	"ptah.run/engine/builtin"
	"ptah.run/feature/synonym"
)

// TestGetOrderedCreateStatements_KeyBesideASynonym_HappyPath renders nt, whose
// primary key nobody named, beside a synonym the declaration holds. A synonym
// nt_pkey takes the name the render derives, so the key takes nt_pkey1, the
// name a plan of the same declaration gives it. Written as nt_pkey, the render
// applied to an empty SQL Server 2025 database fails with error 2714 at
// CREATE SYNONYM [nt_pkey] (r18, stokaro/ptah#7414). A synonym of another name
// leaves the key nt_pkey.
func TestGetOrderedCreateStatements_KeyBesideASynonym_HappyPath(t *testing.T) {
	tests := []struct {
		name    string
		synonym string
		want    string
	}{
		{name: "a synonym of the derived name", synonym: "nt_pkey", want: "CONSTRAINT [nt_pkey1] PRIMARY KEY ([id])"},
		{name: "a synonym of the derived name in another case", synonym: "NT_PKEY", want: "CONSTRAINT [nt_pkey1] PRIMARY KEY ([id])"},
		{name: "control: a synonym of another name", synonym: "s", want: "CONSTRAINT [nt_pkey] PRIMARY KEY"},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			database := &schemamodel.Database{
				Tables: []schemamodel.Table{{StructName: "N", Name: "nt"}},
				Fields: []schemamodel.Field{{StructName: "N", Name: "id", Type: "int", Primary: true}},
				FeatureObjects: must.Must(schemaext.NewObjects(synonym.DeclaredObject(synonym.DesiredSynonym{
					Synonym: synonym.Synonym{Schema: "dbo", Name: test.synonym, Target: "dbo.nt"},
				}))),
			}

			statements, err := builtin.GetOrderedCreateStatements(database, "sqlserver")

			c.Assert(err, qt.IsNil)
			c.Assert(strings.Join(statements, "\n"), qt.Contains, test.want)
		})
	}
}
