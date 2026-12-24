package clickhouse

import (
	"fmt"
	"slices"
	"strings"

	"ptah.run/core/ast"
	"ptah.run/core/objectidentity"
	"ptah.run/core/plangraph"
	"ptah.run/core/platform/identifier"
	"ptah.run/core/schemaext"
	"ptah.run/dialect/clickhouse/chast"
	"ptah.run/dialect/clickhouse/chschema"
)

// viewSecurityProbeNote says in the plan what the statements after it are for.
const viewSecurityProbeNote = "The server refuses a view if a privilege for its SQL SECURITY clause is missing. " +
	"The probe asks for it ahead of the first DROP, so a refusal leaves every view in place."

// viewSecurityProbes asks the server whose rights every view that nodes create
// may run with, once for each database and clause. A plan that drops a view or
// a table in order to create a view under its name runs them ahead of its first
// drop. The statements run without a transaction, so a CREATE the server
// refuses after the DROP leaves nothing under the name, and a materialized view
// misses the rows inserted until the next plan succeeds.
//
// The server refuses a clause that names an account, or the mode NONE, to an
// account without the privilege for it: measured on 24.10, 26.3 and 26.12, code
// 497 without SET DEFINER on that account or without ALLOW SQL SECURITY NONE,
// also where the view has the clause already, and code 192 for an account that
// does not exist. A refreshable view needs more, whatever its clause says; see
// [refreshEngine]. Another view needs no privilege and gets no probe.
//
// The probe is a view rather than an ALTER of the view the plan drops. An ALTER
// needs a privilege the plan does not need otherwise, and it does not ask for
// the privileges of the account that the clause names; see [refreshEngine].
func viewSecurityProbes(nodes []ast.Node, semantics identifier.Semantics) ([]ast.Node, error) {
	builder := objectidentity.NewBuilder(semantics)
	var probes []*chast.ProbeViewSecurity
	for _, node := range nodes {
		probe, needed, err := viewSecurityProbe(node, builder)
		if err != nil {
			return nil, err
		}
		if !needed {
			continue
		}
		same := slices.IndexFunc(probes, func(other *chast.ProbeViewSecurity) bool {
			return other.Database == probe.Database && other.Security == probe.Security
		})
		switch {
		case same < 0:
			probes = append(probes, probe)
		case probes[same].RefreshEngine == "":
			probes[same].RefreshEngine = probe.RefreshEngine
		}
	}
	if len(probes) == 0 {
		return nil, nil
	}
	statements := []ast.Node{&ast.CommentNode{Text: viewSecurityProbeNote, ExplainsNext: true}}
	for _, probe := range probes {
		statements = append(statements, &ast.ExtensionStatement{Payload: probe, Transaction: plangraph.TransactionForbidden})
	}
	return statements, nil
}

// viewSecurityProbe is the probe for the view node creates, and whether the
// server can refuse to run the view with the rights it asks for.
func viewSecurityProbe(node ast.Node, builder objectidentity.Builder) (*chast.ProbeViewSecurity, bool, error) {
	var view objectidentity.ID
	var facets schemaext.Facets
	switch create := node.(type) {
	case *ast.CreateViewNode:
		view, facets = builder.SchemaScoped(objectidentity.KindView, create.Name), create.Facets
	case *ast.CreateMaterializedViewNode:
		view, facets = builder.SchemaScoped(objectidentity.KindMatView, create.Name), create.Facets
	default:
		return nil, false, nil
	}
	security, found, err := schemaext.FacetAs[*chschema.DesiredViewSecurity](facets, chschema.ViewSecurityKind)
	if err != nil {
		return nil, false, fmt.Errorf("%s: %w", view, err)
	}
	engine, err := refreshEngine(facets)
	if err != nil {
		return nil, false, fmt.Errorf("%s: %w", view, err)
	}
	probe := &chast.ProbeViewSecurity{Database: view.Schema.Authored(), RefreshEngine: engine}
	if found && security != nil {
		probe.Security = security.ViewSecurity
	}
	return probe, engine != "" || probe.Security.Definer != "" || probe.Security.Mode == chschema.SecurityNone, nil
}

// refreshEngine is the engine of a probe that also asks for the privileges a
// refresh needs, empty for a view that does not refresh, and where the probe
// cannot ask.
//
// Measured on 26.3 and 26.12: to create a refreshable materialized view without
// APPEND, the server requires that the definer has SELECT, INSERT, CREATE TABLE
// and DROP TABLE on the database, because each refresh replaces a table as that
// account. For a clause that names no account, and for a view without a clause,
// the definer is the account that runs the plan. 24.10 does not check it. A
// Replicated database takes such a view
// only with a replicated engine, so the probe has the engine family of the
// view. It cannot repeat the Keeper path of an engine with arguments, and a
// view with a target table takes only the columns of that table. Both keep the
// probe of the clause alone; the second holds no rows that a drop loses.
func refreshEngine(facets schemaext.Facets) (string, error) {
	refresh, found, err := schemaext.FacetAs[*chschema.DesiredRefresh](facets, chschema.RefreshKind)
	if err != nil {
		return "", err
	}
	if !found || refresh == nil || refresh.Append {
		return "", nil
	}
	storage, found, err := schemaext.FacetAs[*chschema.DesiredViewStorage](facets, chschema.ViewStorageKind)
	if err != nil {
		return "", err
	}
	if !found || storage == nil {
		return "MergeTree", nil
	}
	if storage.Inner == nil {
		return "", nil
	}
	name, arguments, _ := strings.Cut(storage.Inner.Engine, "(")
	for _, family := range []string{"Replicated", "Shared"} {
		if !strings.HasPrefix(strings.TrimSpace(name), family) {
			continue
		}
		if strings.Trim(arguments, " )") != "" {
			return "", nil
		}
		return family + "MergeTree", nil
	}
	return "MergeTree", nil
}
