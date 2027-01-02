package toposort_test

import (
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/internal/toposort"
)

func TestStable(t *testing.T) {
	tests := []struct {
		name         string
		nodes        []string
		dependencies map[string][]string
		want         []string
	}{
		{name: "no nodes", want: make([]string, 0)},
		{name: "independent nodes keep caller order", nodes: []string{"c", "a", "b"}, want: []string{"c", "a", "b"}},
		{
			name:         "dependencies come before their dependents",
			nodes:        []string{"tasks", "memberships", "projects", "accounts"},
			dependencies: map[string][]string{"tasks": {"projects"}, "projects": {"accounts"}, "memberships": {"accounts"}},
			want:         []string{"accounts", "memberships", "projects", "tasks"},
		},
		{
			name:         "a cycle keeps caller order",
			nodes:        []string{"a", "b", "c"},
			dependencies: map[string][]string{"a": {"b"}, "b": {"a"}},
			want:         []string{"a", "b", "c"},
		},
		{
			name:         "a cycle precedes its dependents",
			nodes:        []string{"audit", "item", "order"},
			dependencies: map[string][]string{"audit": {"order"}, "item": {"order"}, "order": {"item"}},
			want:         []string{"item", "order", "audit"},
		},
		{
			name:         "a cycle follows what it depends on, and its members stay together",
			nodes:        []string{"a", "b", "c", "d"},
			dependencies: map[string][]string{"a": {"c", "d"}, "c": {"a"}},
			want:         []string{"b", "d", "a", "c"},
		},
		{
			name:         "a cycle behind a cycle",
			nodes:        []string{"a", "b", "c", "d"},
			dependencies: map[string][]string{"a": {"b", "c"}, "b": {"a"}, "c": {"d"}, "d": {"c"}},
			want:         []string{"c", "d", "a", "b"},
		},
		{
			name:         "a dependency on itself or on a node nobody names orders nothing",
			nodes:        []string{"b", "a"},
			dependencies: map[string][]string{"b": {"b", "elsewhere"}, "elsewhere": {"a"}},
			want:         []string{"b", "a"},
		},
		{
			name:         "a repeated dependency counts once, and a repeated node stands where it is first",
			nodes:        []string{"b", "a", "b"},
			dependencies: map[string][]string{"b": {"a", "a"}},
			want:         []string{"a", "b"},
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			c.Assert(toposort.Stable(test.nodes, test.dependencies), qt.DeepEquals, test.want)
		})
	}
}

func TestCycles(t *testing.T) {
	tests := []struct {
		name         string
		nodes        []string
		dependencies map[string][]string
		want         [][]string
	}{
		{name: "no nodes"},
		{name: "a chain", nodes: []string{"a", "b"}, dependencies: map[string][]string{"a": {"b"}}},
		{name: "a node on itself", nodes: []string{"a"}, dependencies: map[string][]string{"a": {"a"}}},
		{
			name:         "members in caller order, without the node that reads the cycle",
			nodes:        []string{"c", "b", "a"},
			dependencies: map[string][]string{"a": {"b"}, "b": {"c"}, "c": {"b"}},
			want:         [][]string{{"c", "b"}},
		},
		{
			name:         "through a node nobody names",
			nodes:        []string{"a", "b"},
			dependencies: map[string][]string{"a": {"x"}, "x": {"b"}, "b": {"a"}},
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			c.Assert(toposort.Cycles(test.nodes, test.dependencies), qt.DeepEquals, test.want)
		})
	}
}
