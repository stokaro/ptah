package generator

import (
	"cmp"
	"context"
	"fmt"
	"io"
	"slices"

	"ptah.run/catalog"
	"ptah.run/core/ast"
	"ptah.run/core/difftypes"
	"ptah.run/core/platform/capability"
	"ptah.run/core/renderer"
	"ptah.run/core/schemamodel"
	"ptah.run/internal/chsecret"
)

// withoutHiddenViews takes out of reverse, the rollback of a change, every view it
// would create or replace with a query the server returned with a part hidden,
// and returns a note for each. A file cannot hold what nobody but the server
// knows, and one that held the text the server shows would create a view with
// that text for its password. The view a change replaced then stays as the change
// left it, and one the change dropped stays dropped.
//
// Only ClickHouse hides a part of a query, so on any other dialect it changes
// nothing.
func withoutHiddenViews(reverse *difftypes.SchemaDiff, dialect string) []string {
	var notes []string
	hides := func(kind, name, body, left string) bool {
		if !chsecret.HidesOn(dialect, body) {
			return false
		}
		notes = append(notes, fmt.Sprintf("this rollback %s %s %s: ClickHouse hides a part of the query it had, so restore the view by hand", left, kind, name))
		return true
	}
	const kept, dropped = "does not restore", "does not create again"
	reverse.ViewsModified = slices.DeleteFunc(slices.Clone(reverse.ViewsModified), func(view difftypes.ViewDiff) bool {
		return hides("view", view.ViewName, view.Desired.Body, kept)
	})
	reverse.MaterializedViewsModified = slices.DeleteFunc(slices.Clone(reverse.MaterializedViewsModified), func(view difftypes.MaterializedViewDiff) bool {
		return hides("materialized view", view.ViewName, view.Desired.Body, kept)
	})
	reverse.ViewsAdded = slices.DeleteFunc(slices.Clone(reverse.ViewsAdded), func(view schemamodel.View) bool {
		return hides("view", view.Name, view.Body, dropped)
	})
	reverse.MaterializedViewsAdded = slices.DeleteFunc(slices.Clone(reverse.MaterializedViewsAdded), func(view schemamodel.MaterializedView) bool {
		return hides("materialized view", view.Name, view.Body, dropped)
	})
	return notes
}

// withoutMaskedNodes takes out of nodes, the statements of a rollback, each one that
// would write a definition the server returned with a part hidden: a table with a
// password in its engine, or a column whose default calls encrypt(). It returns a
// note for each, like [withoutHiddenViews]. A rebuild needs its copy table
// for the INSERT, EXCHANGE and DROP that follow. Refuse that rollback as a
// whole if the copy would have a masked definition.
func withoutMaskedNodes(
	ctx context.Context,
	service renderer.Service,
	nodes []ast.Node,
	reverse *difftypes.SchemaDiff,
	current *catalog.Database,
	dialect string,
	caps capability.Capabilities,
) ([]ast.Node, []string, error) {
	if !chsecret.AnyHidden(dialect, current) {
		return nodes, nil, nil
	}
	var kept []ast.Node
	var notes []string
	for _, node := range nodes {
		output, err := renderer.Render(ctx, service, renderer.Request{Target: dialect, Capabilities: caps, Nodes: []ast.Node{node}, Form: renderer.FormText})
		if err != nil {
			return nil, nil, err
		}
		fragments, err := output.SQLFragments()
		if err != nil {
			return nil, nil, err
		}
		object := ""
		for _, fragment := range fragments {
			object = cmp.Or(object, chsecret.MaskedObject(dialect, fragment))
		}
		if object == "" {
			kept = append(kept, node)
			continue
		}
		// Only a table that the rollback adds can be restored by hand.
		// The planner creates a rebuild copy under a separate name.
		if create, ok := node.(*ast.CreateTableNode); ok && !slices.Contains(reverse.TablesAdded.Names(), create.Name) {
			return nil, nil, fmt.Errorf("%w: cannot rebuild %s because ClickHouse hides part of its definition. Write the rollback by hand", chsecret.ErrMasked, object)
		}
		notes = append(notes, fmt.Sprintf("this rollback does not restore a definition of %s: ClickHouse hides a part of it, so restore it by hand", object))
	}
	return kept, slices.Compact(notes), nil
}

// warningNotes are notes as comments of a rollback file.
func warningNotes(notes []string) []ast.Node {
	nodes := make([]ast.Node, 0, len(notes))
	for _, text := range notes {
		nodes = append(nodes, ast.NewComment("WARNING: "+text))
	}
	return nodes
}

// reportNotRestored writes the notes of a rollback to w as warnings, so that the
// author of the change reads them before the file is needed. w may be nil.
func reportNotRestored(w io.Writer, notes []string) {
	if w == nil {
		return
	}
	for _, text := range notes {
		_, _ = fmt.Fprintf(w, "warning: %s\n", text)
	}
}
