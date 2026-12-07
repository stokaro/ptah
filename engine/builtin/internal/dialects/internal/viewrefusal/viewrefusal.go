// Package viewrefusal holds the refusal every renderer but SQL Server's makes
// for a view that declares attributes of its own WITH clause.
//
// [ptah.run/core/schemamodel.View.Attributes] carries SQL Server's
// SCHEMABINDING and VIEW_METADATA, which only the SQL Server renderer writes
// and only the SQL Server reader reads back. Another renderer that wrote the
// view without them would create a view that is not the one declared, and
// every later comparison would find the attribute missing and replace the
// view again. So the PostgreSQL family, MySQL, MariaDB, SQLite, ClickHouse
// and Oracle refuse the view by name. The YDB renderer refuses it with a
// message of its own, because YDB has a WITH clause that takes one other
// option.
//
// It also holds the refusal every renderer but PostgreSQL's makes for a view
// or a materialized view that declares an owner, and for one that carries
// PostgreSQL options:
// [ptah.run/core/ast.CreateViewNode.Options] and
// [ptah.run/core/ast.CreateMaterializedViewNode.Options], the refusal of
// WITH LOCAL CHECK OPTION by the renderers whose target has no level, and the
// refusal of a view's IF NOT EXISTS by every renderer.
package viewrefusal

import (
	"fmt"
	"strings"

	"ptah.run/core/ast"
	"ptah.run/core/ptaherr"
)

// Attributes reports a view's attributes a renderer has no clause for,
// wrapping [ptaherr.ErrUnsupportedFeature], or nil when the view declares
// none.
func Attributes(dialect, view string, attributes []string) error {
	if len(attributes) == 0 {
		return nil
	}
	return fmt.Errorf(
		"%w: %s: view %s declares WITH %s, which only SQL Server has; a view created without it is not the view declared",
		ptaherr.ErrUnsupportedFeature, dialect, view, strings.Join(attributes, ", "))
}

// Options reports the PostgreSQL options of a view or a materialized view a
// renderer has no clause for, wrapping [ptaherr.ErrUnsupportedFeature], or nil
// when it carries none. kind is "view" or "materialized view".
//
// The options come from the declaration, and a declaration may reach a target
// other than PostgreSQL. Writing the object without them would drop a
// security_invoker or a storage parameter in silence, and the next comparison
// would find it missing again.
func Options(dialect, kind, name string, options []string) error {
	if len(options) == 0 {
		return nil
	}
	return fmt.Errorf(
		"%w: %s: %s %s carries the PostgreSQL options %s, which this target has no clause for",
		ptaherr.ErrUnsupportedFeature, dialect, kind, name, strings.Join(options, ", "))
}

// Owner reports the owner a view or a materialized view declares on a target
// whose renderer does not write one, wrapping [ptaherr.ErrUnsupportedFeature],
// or nil when it declares none. kind is "view" or "materialized view".
//
// A view written without it would belong to the role that applies the plan,
// and the declaration would say otherwise.
func Owner(dialect, kind, name, owner string) error {
	if owner == "" {
		return nil
	}
	return fmt.Errorf(
		"%w: %s: %s %s declares owner %q, and Ptah does not manage the owner of a %s on this target",
		ptaherr.ErrUnsupportedFeature, dialect, kind, name, owner, kind)
}

// IfNotExists reports a view that asks for IF NOT EXISTS, wrapping
// [ptaherr.ErrUnsupportedFeature], or nil when it does not ask for it.
//
// Only the parser sets the guard, from a schema file the reader converts to a
// model, and a node built from a model carries none. A plan creates a view
// where it knows none exists; writing the statement without the guard would
// fail where the node asked for a skip.
func IfNotExists(dialect string, view *ast.CreateViewNode) error {
	if !view.IfNotExists {
		return nil
	}
	return fmt.Errorf("%w: %s: view %s asks for IF NOT EXISTS, which a plan does not write",
		ptaherr.ErrUnsupportedFeature, dialect, view.Name)
}

// LocalCheck reports a view that asks for WITH LOCAL CHECK OPTION on a target
// whose check option has no level, wrapping [ptaherr.ErrUnsupportedFeature],
// or nil when the view does not ask for it.
//
// SQL Server and Oracle take WITH CHECK OPTION alone. Writing that for a LOCAL
// view would create a view that checks rows against the views it reads too,
// and refuses rows the declared view takes.
func LocalCheck(dialect string, view *ast.CreateViewNode) error {
	if !view.WithCheck || !view.LocalCheck {
		return nil
	}
	return fmt.Errorf(
		"%w: %s: view %s asks for WITH LOCAL CHECK OPTION, and this target's check option has no LOCAL level",
		ptaherr.ErrUnsupportedFeature, dialect, view.Name)
}

// Security refuses a MySQL view security mode on a target that cannot write
// that clause. Dropping it would change whose privileges run the view.
func Security(dialect string, view *ast.CreateViewNode) error {
	if strings.TrimSpace(view.Security) == "" {
		return nil
	}
	return fmt.Errorf("%w: %s: view %s declares SQL SECURITY %s, which only MySQL and MariaDB views support",
		ptaherr.ErrUnsupportedFeature, dialect, view.Name, view.Security)
}

// Definer refuses a view that names the account it runs as on a target whose
// views have no definer clause: created without it, the view would not run as
// the account the plan named.
func Definer(dialect string, view *ast.CreateViewNode) error {
	if view.Definer == "" {
		return nil
	}
	return fmt.Errorf("%w: %s: view %s names its definer %s, which only MySQL and MariaDB views have",
		ptaherr.ErrUnsupportedFeature, dialect, view.Name, view.Definer)
}
