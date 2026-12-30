package chdictionary

import (
	"cmp"
	"fmt"
	"slices"
	"strings"

	"ptah.run/catalog"
	"ptah.run/core/ast"
	"ptah.run/core/coverage"
	"ptah.run/core/difftypes"
	"ptah.run/core/schemaext"
	"ptah.run/core/schemamodel"
	"ptah.run/internal/tableref"
)

// CheckTableNames rejects a table and a dictionary that share a ClickHouse
// name. A plan must not replace one kind of object with the other.
func CheckTableNames(desired *schemamodel.Database, current *catalog.Database, defaultSchema string) error {
	key := func(schema, name string) string {
		return tableref.Canonical(cmp.Or(schema, defaultSchema), name)
	}
	dictionaries := make(map[string]bool)
	for _, d := range desired.Dictionaries {
		dictionaries[key(d.Schema, d.Name)] = true
	}
	for _, t := range current.Tables {
		if name := key(t.Schema, t.Name); dictionaries[name] {
			return fmt.Errorf("cannot declare dictionary %q: a table has that name", name)
		}
	}
	for _, d := range current.Dictionaries {
		dictionaries[key(d.Schema, d.Name)] = true
	}
	for _, t := range desired.Tables {
		if name := key(t.Schema, t.Name); dictionaries[name] {
			return fmt.Errorf("cannot declare table %q: a dictionary has that name", name)
		}
	}
	return nil
}

// Changes compares definitions without treating an unread object as absent.
func Changes(desired []schemaext.Dictionary, current *catalog.Database, defaultSchema string, limits coverage.Set) ([]difftypes.DictionaryChange, error) {
	key := func(d schemaext.Dictionary) string {
		return tableref.Canonical(cmp.Or(d.Schema, defaultSchema), d.Name)
	}
	held := make(map[string]schemaext.Dictionary)
	for _, d := range current.Dictionaries {
		held[key(d)] = d
	}
	seen := make(map[string]bool)
	var changes []difftypes.DictionaryChange
	for _, d := range desired {
		if _, err := Statement(d); err != nil {
			return nil, err
		}
		name := key(d)
		if seen[name] {
			return nil, fmt.Errorf("duplicate dictionary %q", name)
		}
		seen[name] = true
		for _, unread := range current.UnmodeledObjects {
			if unread.Kind == "dictionary" && tableref.Canonical(cmp.Or(unread.Schema, defaultSchema), unread.Name) == name {
				return nil, fmt.Errorf("dictionary %q cannot be compared: %s", name, unread.Reason)
			}
		}
		before, ok := held[name]
		if ok {
			left, right := before, d
			left.Schema = cmp.Or(left.Schema, defaultSchema)
			right.Schema = cmp.Or(right.Schema, defaultSchema)
			if Same(left, right) {
				continue
			}
		}
		changes = append(changes, difftypes.DictionaryChange{Before: before, After: d})
	}
	for _, before := range current.Dictionaries {
		if len(desired) > 0 && !seen[key(before)] && limits.DescribesSchema(cmp.Or(before.Schema, defaultSchema)) {
			changes = append(changes, difftypes.DictionaryChange{Before: before})
		}
	}
	return changes, nil
}

// Arrange inserts a dictionary after its source and before the views and
// defaults that call it. A drop must precede the drop of the source.
func Arrange(nodes []ast.Node, changes []difftypes.DictionaryChange) ([]ast.Node, error) {
	if len(changes) == 0 {
		return nodes, nil
	}
	// Preserve the planner's order among unrelated declarations. A caller
	// can occur earlier than its source, so defer it until that source exists.
	// A table that supplies one dropped dictionary is not a consumer of all
	// other dropped dictionaries. Treating every such table as a consumer
	// creates spurious cycles when independent sources are dropped together.
	sources := make(map[string]bool)
	for _, change := range changes {
		if change.After.Name != "" {
			continue
		}
		db, table, err := sourceTable(change.Before)
		if err != nil {
			return nil, err
		}
		sources[tableref.Canonical(db, table)] = true
	}
	dependencies := make(map[int][]int)
	for _, change := range changes {
		d := change.After
		drop := d.Name == ""
		var sql string
		var err error
		if drop {
			d = change.Before
			sql = "DROP DICTIONARY " + quoted(d)
		} else {
			render := Statement
			if change.Before.Name != "" {
				render = Replacement
			}
			sql, err = render(d)
			if err != nil {
				return nil, err
			}
		}
		database, table, err := sourceTable(d)
		if err != nil {
			return nil, err
		}
		source := tableref.Canonical(database, table)
		index := len(nodes)
		dictionaryEdges(nodes, dependencies, index, change.After, source, sources)
		nodes = append(nodes, ast.NewRawSQL(sql+";"))
	}
	return orderNodes(nodes, dependencies)
}

func dictionaryEdges(nodes []ast.Node, dependencies map[int][]int, index int, d schemaext.Dictionary, source string, sources map[string]bool) {
	drop := d.Name == ""
	for i, node := range nodes {
		name, body, removed := relation(node)
		if name == "" || drop != removed {
			continue
		}
		if drop {
			if name == source {
				dependencies[i] = append(dependencies[i], index)
			} else if !sources[name] {
				dependencies[index] = append(dependencies[index], i)
			}
			continue
		}
		if name == source {
			dependencies[index] = append(dependencies[index], i)
		}
		if readsDictionary(body, d) {
			dependencies[i] = append(dependencies[i], index)
		}
	}
}

func orderNodes(nodes []ast.Node, dependencies map[int][]int) ([]ast.Node, error) {
	ordered := make([]ast.Node, 0, len(nodes))
	visited := make([]bool, len(nodes))
	visiting := make([]bool, len(nodes))
	var emit func(int) error
	emit = func(i int) error {
		if visited[i] {
			return nil
		}
		if visiting[i] {
			return fmt.Errorf("a ClickHouse dictionary and its source depend on each other")
		}
		visiting[i] = true
		for _, j := range dependencies[i] {
			if err := emit(j); err != nil {
				return err
			}
		}
		visiting[i] = false
		visited[i] = true
		ordered = append(ordered, nodes[i])
		return nil
	}
	for i := range nodes {
		if err := emit(i); err != nil {
			return nil, err
		}
	}
	return ordered, nil
}

func readsDictionary(body string, d schemaext.Dictionary) bool {
	if body == "" {
		return false
	}
	// A default can contain several calls. String constants are read as
	// tokens, so a similarly named dictionary cannot match by prefix.
	r, err := read(body)
	if err != nil {
		return true
	}
	names := []string{d.Name, tableref.Canonical(d.Schema, d.Name)}
	for len(r.words) >= 3 {
		call := strings.ToLower(r.words[0].Value)
		r.words = r.words[1:]
		if !strings.HasPrefix(call, "dict") || !r.take("(") {
			continue
		}
		if name, ok := r.quoted(); ok && slices.Contains(names, name) {
			return true
		}
	}
	return false
}

func relation(node ast.Node) (name, body string, drop bool) {
	switch n := node.(type) {
	case *ast.CreateViewNode:
		return n.Name, n.Body, false
	case *ast.CreateMaterializedViewNode:
		return n.Name, n.Body, false
	case *ast.CreateTableNode:
		var expressions []string
		for _, c := range n.Columns {
			expressions = append(expressions, c.GeneratedExpression, c.Check)
			if c.Default != nil {
				expressions = append(expressions, c.Default.Expression)
			}
		}
		return n.Name, strings.Join(expressions, " "), false
	case *ast.DropTableNode:
		return n.Name, "", true
	case *ast.DropViewNode:
		return n.Name, "", true
	case *ast.DropMaterializedViewNode:
		return n.Name, "", true
	}
	return "", "", false
}
