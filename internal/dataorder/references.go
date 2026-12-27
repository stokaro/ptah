package dataorder

import (
	"fmt"
	"slices"
	"strings"

	"ptah.run/catalog"
)

// ParentsFirst puts each item after its parents. The second return value
// names an item in a cycle by its input index, or is -1 on success.
// Each list in parents names the input indexes on which that item depends.
func ParentsFirst[T any](items []T, parents [][]int) ([]T, int) {
	const (
		unseen = iota
		visiting
		done
	)
	state := make([]int, len(items))
	ordered := make([]T, 0, len(items))
	var visit func(int) int
	visit = func(i int) int {
		switch state[i] {
		case visiting:
			return i
		case done:
			return -1
		}
		state[i] = visiting
		slices.Sort(parents[i])
		for _, p := range parents[i] {
			if cycle := visit(p); cycle >= 0 {
				return cycle
			}
		}
		state[i] = done
		ordered = append(ordered, items[i])
		return -1
	}
	for i := range items {
		if state[i] == unseen {
			if cycle := visit(i); cycle >= 0 {
				return nil, cycle
			}
		}
	}
	return ordered, -1
}

// ReferencedRows orders a table's inserts using its self-referencing foreign
// keys. Callers must provide all rows of the table in a deterministic order.
// A checkpoint cannot defer unresolved references to a later migration.
func ReferencedRows(rows []map[string]any, references []catalog.Constraint) ([]map[string]any, error) {
	if len(references) == 0 || len(rows) == 0 {
		return rows, nil
	}
	parents := make([][]int, len(rows))
	for _, fk := range references {
		if err := addRowParents(rows, fk, parents); err != nil {
			return nil, err
		}
	}
	ordered, cycle := ParentsFirst(rows, parents)
	if cycle >= 0 {
		return nil, fmt.Errorf("foreign key cycle at row %d", cycle+1)
	}
	return ordered, nil
}

func addRowParents(rows []map[string]any, fk catalog.Constraint, parents [][]int) error {
	child, parent := fk.ColumnNamesOrDefault(), fk.ForeignColumnsOrDefault()
	if len(child) == 0 || len(child) != len(parent) {
		return fmt.Errorf("cannot determine columns for foreign key %s", fk.Name)
	}
	positions := make(map[string]int, len(rows))
	for i, row := range rows {
		key, err := tuple(row, parent)
		if err != nil {
			return err
		}
		if key != "" {
			positions[key] = i
		}
	}
	for i, row := range rows {
		key, err := tuple(row, child)
		if err != nil {
			return err
		}
		if key == "" {
			continue
		}
		p, ok := positions[key]
		if !ok {
			return fmt.Errorf("cannot find the parent of row %d for foreign key %s", i+1, fk.Name)
		}
		if p != i {
			parents[i] = append(parents[i], p)
		}
	}
	return nil
}

// HasReference reports whether a row needs a parent for fk. A table can
// stand alone when every referencing tuple contains an SQL NULL.
func HasReference(rows []map[string]any, fk catalog.Constraint) (bool, error) {
	columns := fk.ColumnNamesOrDefault()
	if len(rows) != 0 && len(columns) == 0 {
		return false, fmt.Errorf("cannot determine columns for foreign key %s", fk.Name)
	}
	for _, row := range rows {
		key, err := tuple(row, columns)
		if err != nil {
			return false, err
		}
		if key != "" {
			return true, nil
		}
	}
	return false, nil
}

// Length prefixes keep composite keys distinct even when values contain
// separators. An SQL NULL does not create an edge to a parent row.
func tuple(row map[string]any, columns []string) (string, error) {
	var key strings.Builder
	for _, column := range columns {
		value, ok := row[column]
		if !ok {
			return "", fmt.Errorf("foreign key needs missing column %s", column)
		}
		if value == nil {
			return "", nil
		}
		text := fmt.Sprint(value)
		if b, ok := value.([]byte); ok {
			text = string(b)
		}
		fmt.Fprintf(&key, "%d:%s", len(text), text)
	}
	return key.String(), nil
}
