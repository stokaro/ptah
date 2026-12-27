package mysql

import (
	"fmt"
	"slices"
	"strings"

	"ptah.run/core/difftypes"
	"ptah.run/core/platform/descriptor"
	"ptah.run/core/ptaherr"
	"ptah.run/internal/descriptortable"
	"ptah.run/internal/sqlident"
	"ptah.run/internal/viewcolumns"
)

// viewColumnNames holds each descriptor's ViewColumnNames.
var viewColumnNames = descriptortable.New(func(described descriptor.Dialect) descriptor.ViewColumnNames {
	return described.ViewColumnNames
})

// refuseUnnamedViewColumns refuses a plan that creates or replaces a view whose
// query leaves a column without a name or gives two columns one, where the
// server refuses the statement ([descriptor.Dialect.ViewColumnNames]). The
// statement would stop the plan half way, with the tables before it changed. A
// query whose text leaves a doubt is left to the server.
func (p *Planner) refuseUnnamedViewColumns(diff *difftypes.SchemaDiff) error {
	rule := viewColumnNames.Get(p.targetDialect())
	for _, view := range diff.ViewsAdded {
		if err := p.refuseViewColumns("view", view.Name, view.Body, rule); err != nil {
			return err
		}
	}
	for _, change := range diff.ViewsModified {
		if err := p.refuseViewColumns("view", change.Desired.Name, change.Desired.Body, rule); err != nil {
			return err
		}
	}
	rule.Unnamed = ""
	for _, view := range diff.MaterializedViewsAdded {
		if err := p.refuseViewColumns("materialized view", view.Name, view.Body, rule); err != nil {
			return err
		}
	}
	for _, change := range diff.MaterializedViewsModified {
		if err := p.refuseViewColumns("materialized view", change.Desired.Name, change.Desired.Body, rule); err != nil {
			return err
		}
	}
	return nil
}

func (p *Planner) refuseViewColumns(noun, name, body string, rule descriptor.ViewColumnNames) error {
	if name == "" || rule.Unnamed == "" && rule.Repeated == "" {
		return nil
	}
	dialect := p.targetDialect()
	start, end, err := viewcolumns.FirstQuery(body, dialect)
	if err != nil {
		return nil
	}
	columns, err := viewcolumns.Columns(body[start:end], dialect)
	if err != nil {
		return nil
	}
	refusal := func(problem, answer string) error {
		subject := noun + " " + name
		return &ptaherr.CapabilityError{Dialect: dialect, Feature: subject, Err: ptaherr.ErrUnsupportedFeature, Message: fmt.Sprintf(
			"%s: %s, and the server answers %s; state the column list of the view, as in CREATE %s %s (...) AS, or give each expression an alias",
			subject, problem, answer, strings.ToUpper(noun), name)}
	}
	seen := make(map[string]int)
	for position, column := range columns {
		text := strings.Join(strings.Fields(column.Text), " ")
		if rule.Unnamed != "" && isUnnamed(column, rule) {
			return refusal(fmt.Sprintf("column %d of its query, %s, has no name", position+1, text), rule.Unnamed)
		}
		if column.Name == "" {
			continue
		}
		// A name the catalog would hold in another spelling is left to the
		// server, which alone says whether two of them are one.
		stored := sqlident.StoredName(dialect, column.Name)
		if first, repeated := seen[stored]; repeated {
			return refusal(fmt.Sprintf("columns %d and %d of its query are both named %s", first+1, position+1, stored), rule.Repeated)
		}
		seen[stored] = position
	}
	return nil
}

// isUnnamed reports an expression whose text proves that it has no name, or a
// word that is an expression.
func isUnnamed(column viewcolumns.Column, rule descriptor.ViewColumnNames) bool {
	return column.Unnamed || column.Name == column.Text && slices.Contains(rule.Expressions, strings.ToUpper(column.Name))
}
