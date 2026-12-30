package pgtableprobe_test

import (
	"context"
	"database/sql"
	"database/sql/driver"
	"errors"
	"strings"
	"testing"

	qt "github.com/frankban/quicktest"
	"github.com/go-extras/go-kit/must"

	"ptah.run/core/objectidentity"
	"ptah.run/core/platform/identifier"
	"ptah.run/core/schemaext"
	"ptah.run/dialect/postgres/pgtable"
	"ptah.run/dialect/postgres/pgtableprobe"
	"ptah.run/internal/dbschema/dbtest"
)

type countedBounds struct {
	probeSession
	opened int
}

func (s *countedBounds) WithRolledBackTransaction(ctx context.Context, label string, body func(context.Context, *sql.Tx) error) (bool, error) {
	s.opened++
	return s.probeSession.WithRolledBackTransaction(ctx, label, body)
}

func TestMatchingPartitionBoundsAvoidProbes(t *testing.T) {
	c := qt.New(t)
	session := &countedBounds{probeSession: probeSession{unavailable: true}}
	r := boundProbeRequest(session, true)
	r.Current.Records = []schemaext.FacetRecord{{Subject: r.Desired.Records[0].Subject, Values: must.Must(schemaext.NewFacets(&pgtable.ObservedPartitionMember{ParentSchema: "App", Parent: "events", Bound: "for values from ('2026-01-01') to ('2027-01-01')"}))}}
	result, err := (pgtableprobe.PartitionMemberService{}).NormalizeFacets(t.Context(), r)
	c.Assert(err, qt.IsNil)
	c.Assert(normalizedBound(c, result), qt.IsNil)
	c.Assert(session.opened, qt.Equals, 0)
}

func TestPartitionBoundProbeTransactions(t *testing.T) {
	for _, tc := range []struct {
		target       string
		transactions int
	}{
		{"postgres", 1},
		{"yugabytedb", 2},
	} {
		t.Run(tc.target, func(t *testing.T) {
			c := qt.New(t)
			var execution boundExecution
			db := dbtest.OpenWithExec(t, func(query string, _ []driver.NamedValue) (dbtest.QueryResult, error) {
				answers := map[string]string{
					"SELECT pg_get_partkeydef($1::regclass)": "RANGE (day)",
					"SELECT pg_get_expr(relpartbound, oid) FROM pg_class WHERE oid = 'pg_temp.ptah_partition_bound_probe'::regclass": partitionBoundSource,
				}
				return dbtest.QueryResult{Columns: []string{"answer"}, Rows: [][]driver.Value{{answers[query]}}}, nil
			}, execution.exec)
			s := &countedBounds{probeSession: probeSession{db: db.SQL}}
			r := boundProbeRequest(s, true)
			r.Target = tc.target
			other := objectidentity.NewBuilder(identifier.ForDialect("postgres")).TableParts("", "e2")
			r.Owners = append(r.Owners, schemaext.ParentState{Subject: other, Desired: true, Current: true})
			r.Desired.Records = append([]schemaext.FacetRecord{{Subject: other, Values: must.Must(schemaext.NewFacets(&pgtable.DesiredPartitionMember{PartitionMember: pgtable.PartitionMember{ParentSchema: "App", Parent: "events", Bound: "FOR VALUES FROM ('bad') TO ('2026-01-01')"}}))}}, r.Desired.Records...)
			result, err := (pgtableprobe.PartitionMemberService{}).NormalizeFacets(t.Context(), r)
			c.Assert(err, qt.IsNil)
			first, _, err := schemaext.FacetAs[*pgtable.DesiredPartitionMember](result.Desired.Records[0].Values, pgtable.PartitionMemberKind)
			c.Assert(err, qt.IsNil)
			c.Assert(first.Normalized, qt.IsNil)
			result.Desired.Records = result.Desired.Records[1:]
			c.Assert(normalizedBound(c, result), qt.IsNotNil)
			c.Assert(s.opened, qt.Equals, tc.transactions)
			c.Assert(execution.copies, qt.Equals, tc.transactions)
		})
	}

}

type boundExecution struct{ copies int }

func (e *boundExecution) exec(query string, _ []driver.NamedValue) (driver.Result, error) {
	e.copies += strings.Count(query, "(LIKE ")
	if strings.Contains(query, "'bad'") {
		return nil, errors.New("invalid bound")
	}
	return driver.RowsAffected(0), nil
}
