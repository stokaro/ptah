// Package searchednames finds a name that two databases read as two objects.
//
// A PostgreSQL-family server prints a name in a default, a CHECK or a view body
// without its schema where the session's search path finds it. A plan runs that
// text on another database, where the same path can find another object by that
// name.
package searchednames

import (
	"cmp"
	"context"
	"fmt"
	"slices"
	"strconv"
	"strings"

	"ptah.run/internal/pgidentlist"
	"ptah.run/internal/schemaselection"
)

// Names is what one database holds in the schemas of a search path, and what
// definitions of its own use of that.
type Names struct {
	path    []string
	held    map[name][]Object
	used    []Object
	created func(Object) bool
}

// name is what a definition writes for an object without its schema. Objects of
// two kinds do not share a name.
type name struct {
	kind, name string
}

// Two kinds of an [Object]. A relation is a table, a view, a materialized view or
// a sequence.
const (
	Relation = "relation"
	Function = "function"
)

// Object is an object that a definition can name.
type Object struct {
	// Kind is the kind as a message names it: [Relation], [Function] or another
	// one, such as type or operator.
	Kind string
	// Schema and Name are the object's own.
	Schema, Name string
	// Aggregate reports whether a function is an aggregate.
	Aggregate bool
	// arguments are the types a function or an operator takes. The last optional
	// ones have a default, and a variadic function takes any number.
	arguments []argument
	optional  int
	variadic  bool
	// extension is the extension the object belongs to, or empty.
	extension string
}

// argument is a type and its category in pg_type.
type argument struct {
	category, name string
}

// PathOf reads the search path that the session of q searches. That is not
// always the one its URL asks for: a pooling proxy can refuse the parameter or
// drop it. A schema the path lists and the database does not hold is kept, since
// a replay or a plan can create it. The entry $user is the schema of the
// session's user, and is left out where there is none.
func PathOf(ctx context.Context, q schemaselection.RowsQuerier) ([]string, error) {
	setting, user, err := setPath(ctx, q)
	if err != nil {
		return nil, fmt.Errorf("read the session's search_path: %w", err)
	}
	listed, ok := pgidentlist.Split(setting, ',')
	if !ok {
		return nil, fmt.Errorf("the session's search_path %q is not a list of schema names", setting)
	}
	if !slices.Contains(listed, userEntry) {
		return listed, nil
	}
	held, err := schemaselection.Selection{}.ResolveSearchPath(ctx, q)
	if err != nil {
		return nil, err
	}
	path := make([]string, 0, len(listed))
	for _, schema := range listed {
		if schema != userEntry {
			path = append(path, schema)
		} else if slices.Contains(held, user) {
			path = append(path, user)
		}
	}
	return path, nil
}

// userEntry stands for the schema named as the session's user.
const userEntry = "$user"

// setPath reads the search_path setting of the session of q and its user.
func setPath(ctx context.Context, q schemaselection.RowsQuerier) (setting, user string, err error) {
	rows, err := q.QueryContext(ctx, "SELECT current_setting('search_path'), current_user::text")
	if err != nil {
		return "", "", err
	}
	defer func() { _ = rows.Close() }()
	for rows.Next() {
		if err := rows.Scan(&setting, &user); err != nil {
			return "", "", err
		}
	}
	return setting, user, rows.Err()
}

// On reads what the database of q holds in the schemas of path. A path of one
// schema hides nothing, and nothing is read for it.
func On(ctx context.Context, q schemaselection.RowsQuerier, path []string) (*Names, error) {
	names := &Names{path: slices.Clone(path), held: make(map[name][]Object)}
	if len(path) < 2 {
		return names, nil
	}
	places, args := parameters(path)
	held, err := readObjects(ctx, q, heldQuery+"WHERE o.schema IN ("+places+")", args)
	if err != nil {
		return nil, fmt.Errorf("read the names on the search path: %w", err)
	}
	for _, object := range held {
		key := name{kind: object.Kind, name: object.Name}
		names.held[key] = append(names.held[key], object)
	}
	return names, nil
}

// UsedIn reads the objects that the definitions in schemas use in the database
// of q. A foreign key, a partition and a child table name another table with its
// schema in a plan, and are left out.
func UsedIn(ctx context.Context, q schemaselection.RowsQuerier, schemas []string) ([]Object, error) {
	if len(schemas) == 0 {
		return nil, nil
	}
	places, args := parameters(schemas)
	used, err := readObjects(ctx, q, usedQuery+"WHERE u.schema IN ("+places+")", args)
	if err != nil {
		return nil, fmt.Errorf("read what the definitions use: %w", err)
	}
	return used, nil
}

// Using returns n as the names of a source whose definitions use used. created
// reports whether the plan creates an object of the source that the target lacks.
func (n *Names) Using(used []Object, created func(Object) bool) *Names {
	source := *n
	source.used, source.created = used, created
	return &source
}

// Hiding reports whether a schema of the path can hide an object of another one.
func (n *Names) Hiding() bool { return n != nil && len(n.path) > 1 }

// parameters are the places of values in a list and the values.
func parameters(values []string) (places string, args []any) {
	numbers := make([]string, len(values))
	args = make([]any, len(values))
	for i, value := range values {
		numbers[i], args[i] = "$"+strconv.Itoa(i+1), value
	}
	return strings.Join(numbers, ", "), args
}

// readObjects reads the rows of a query over objectColumns.
func readObjects(ctx context.Context, q schemaselection.RowsQuerier, query string, args []any) ([]Object, error) {
	rows, err := q.QueryContext(ctx, query, args...)
	if err != nil {
		return nil, err
	}
	defer func() { _ = rows.Close() }()
	var objects []Object
	for rows.Next() {
		var object Object
		var arguments string
		if err := rows.Scan(&object.Kind, &object.Schema, &object.Name, &object.Aggregate,
			&arguments, &object.optional, &object.variadic, &object.extension); err != nil {
			return nil, err
		}
		for line := range strings.SplitSeq(arguments, "\n") {
			if category, of, found := strings.Cut(line, " "); found {
				object.arguments = append(object.arguments, argument{category: category, name: of})
			}
		}
		objects = append(objects, object)
	}
	return objects, rows.Err()
}

// Path is the search path the names were found on.
func (n *Names) Path() []string { return slices.Clone(n.path) }

// Conflict is an object that a definition of the source names, and the one its
// text names on the target.
type Conflict struct {
	Source, Target Object
}

// Conflict returns the first conflict, by kind and name, between n, the source
// of a plan, and target. It has none where the text of the source has the schema
// of the object, and where the target finds nothing by that name: the statement
// fails there.
func (n *Names) Conflict(target *Names) (Conflict, bool) {
	var conflicts []Conflict
	for _, used := range n.used {
		if other, found := n.otherOn(target, used); found {
			conflicts = append(conflicts, Conflict{Source: used, Target: other})
		}
	}
	if len(conflicts) == 0 {
		return Conflict{}, false
	}
	return slices.MinFunc(conflicts, func(a, b Conflict) int {
		return cmp.Or(cmp.Compare(a.Source.Kind, b.Source.Kind), cmp.Compare(a.Source.Name, b.Source.Name),
			cmp.Compare(a.Source.Schema, b.Source.Schema), cmp.Compare(a.Target.Schema, b.Target.Schema))
	}), true
}

// otherOn returns the object of target that a text of n which means used names
// there.
func (n *Names) otherOn(target *Names, used Object) (Object, bool) {
	key := name{kind: used.Kind, name: used.Name}
	at := slices.Index(n.path, used.Schema)
	before := func(object Object) bool { return slices.Index(n.path, object.Schema) < at }
	hides := func(object Object) bool { return before(object) && object.sameArguments(used) }
	if at < 0 || slices.ContainsFunc(n.held[key], hides) {
		return Object{}, false
	}
	present := slices.ContainsFunc(target.held[key], func(object Object) bool {
		return object.Schema == used.Schema && object.sameArguments(used)
	}) || n.created(used)
	for _, object := range target.held[key] {
		if object.Schema == used.Schema || object.extension != "" && object.extension == used.extension {
			continue
		}
		if object.sameArguments(used) {
			if !present || before(object) {
				return object, true
			}
			continue
		}
		held := slices.ContainsFunc(n.held[key], func(other Object) bool {
			return other.Schema == object.Schema && other.sameArguments(object)
		})
		if object.takesCallOf(used) && (!present || !held) {
			return object, true
		}
	}
	return Object{}, false
}

// sameArguments reports whether a server tells the two apart by their schema
// alone.
func (o Object) sameArguments(other Object) bool {
	return slices.Equal(o.arguments, other.arguments)
}

// takesCallOf reports whether a call that means other can mean o where the
// server finds both. The types of the call are not known, so a type that the
// server converts to the one of o without being asked counts as that one.
func (o Object) takesCallOf(other Object) bool {
	least, most := len(o.arguments)-o.optional, len(o.arguments)
	otherLeast, otherMost := len(other.arguments)-other.optional, len(other.arguments)
	if !o.variadic && !other.variadic && (most < otherLeast || otherMost < least) {
		return false
	}
	if o.variadic || other.variadic {
		return true
	}
	for i := range min(most, otherMost) {
		if !o.arguments[i].converts(other.arguments[i]) {
			return false
		}
	}
	return true
}

// convertingCategories are the categories of pg_type.typcategory that have
// implicit casts between their types: numbers, strings, times, spans, bits and
// network addresses. A pseudo-type such as anyelement takes any type.
const convertingCategories = "NSDTVI"

func (a argument) converts(other argument) bool {
	if a == other || a.category == "P" || other.category == "P" {
		return true
	}
	return a.category == other.category && strings.Contains(convertingCategories, a.category)
}
