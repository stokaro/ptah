// Package toposort orders the tables of a dependency graph, cycles included, by
// one rule for a render and for a plan.
//
// It knows nothing of what a node stands for and imports nothing of Ptah, so
// core/schemamodel, which orders the tables a render creates and names the
// functions that call each other, and core/difftypes, which orders the tables a
// plan creates, both call it.
package toposort

import "slices"

// Stable returns nodes with every node after the ones it depends on.
//
// The members of a cycle stand together, in caller order, after everything the
// cycle depends on and ahead of the nodes that depend on it. Whatever the
// dependencies leave open keeps caller order: among the groups that are ready,
// the one whose first member the caller names first is next. A caller that
// passes its nodes sorted gets an order that does not depend on how its input
// was declared.
//
// A dependency on a node the caller does not name, and one of a node on itself,
// orders nothing. A name nodes repeats is returned where it stands first.
func Stable(nodes []string, dependencies map[string][]string) []string {
	graph := newGraph(nodes, dependencies)
	groups := graph.groups()

	groupOf := make([]int, len(graph.nodes))
	for group, members := range groups {
		for _, member := range members {
			groupOf[member] = group
		}
	}
	waiting := make([]int, len(groups))
	dependents := make([][]int, len(groups))
	for node, needed := range graph.dependencies {
		for _, dependency := range needed {
			group, before := groupOf[node], groupOf[dependency]
			if group != before && !slices.Contains(dependents[before], group) {
				dependents[before] = append(dependents[before], group)
				waiting[group]++
			}
		}
	}

	var ready []int
	for group := range groups {
		if waiting[group] == 0 {
			ready = insertByFirstMember(ready, group, groups)
		}
	}
	ordered := make([]string, 0, len(graph.nodes))
	for len(ready) > 0 {
		group := ready[0]
		ready = ready[1:]
		for _, member := range groups[group] {
			ordered = append(ordered, graph.nodes[member])
		}
		for _, dependent := range dependents[group] {
			if waiting[dependent]--; waiting[dependent] == 0 {
				ready = insertByFirstMember(ready, dependent, groups)
			}
		}
	}
	return ordered
}

// Cycles returns the cycles of the graph [Stable] orders: each group of nodes
// that depend on one another, directly or through others, in caller order. A
// node that depends only on itself is in none.
func Cycles(nodes []string, dependencies map[string][]string) [][]string {
	graph := newGraph(nodes, dependencies)
	var cycles [][]string
	for _, members := range graph.groups() {
		if len(members) < 2 {
			continue
		}
		cycle := make([]string, 0, len(members))
		for _, member := range members {
			cycle = append(cycle, graph.nodes[member])
		}
		cycles = append(cycles, cycle)
	}
	return cycles
}

// graph is a dependency graph over the positions of its nodes in caller order.
type graph struct {
	nodes        []string
	dependencies [][]int
}

func newGraph(nodes []string, dependencies map[string][]string) graph {
	built := graph{nodes: make([]string, 0, len(nodes))}
	position := make(map[string]int, len(nodes))
	for _, node := range nodes {
		if _, repeated := position[node]; !repeated {
			position[node] = len(built.nodes)
			built.nodes = append(built.nodes, node)
		}
	}
	built.dependencies = make([][]int, len(built.nodes))
	for from, node := range built.nodes {
		for _, dependency := range dependencies[node] {
			if to, named := position[dependency]; named && to != from {
				built.dependencies[from] = append(built.dependencies[from], to)
			}
		}
	}
	return built
}

// groups returns the strongly connected components of g: a cycle is one group,
// and a node on no cycle is a group of its own. A group lists its members in
// caller order. It is Tarjan's algorithm.
func (g graph) groups() [][]int {
	var (
		groups  [][]int
		stack   []int
		counter int
		visited = make([]int, len(g.nodes))
		lowest  = make([]int, len(g.nodes))
		onStack = make([]bool, len(g.nodes))
		visit   func(int)
	)
	visit = func(node int) {
		counter++
		visited[node], lowest[node] = counter, counter
		stack = append(stack, node)
		onStack[node] = true
		for _, dependency := range g.dependencies[node] {
			if visited[dependency] == 0 {
				visit(dependency)
				lowest[node] = min(lowest[node], lowest[dependency])
			} else if onStack[dependency] {
				lowest[node] = min(lowest[node], visited[dependency])
			}
		}
		if lowest[node] != visited[node] {
			return
		}
		at := slices.Index(stack, node)
		group := slices.Clone(stack[at:])
		stack = stack[:at]
		for _, member := range group {
			onStack[member] = false
		}
		slices.Sort(group)
		groups = append(groups, group)
	}
	for node := range g.nodes {
		if visited[node] == 0 {
			visit(node)
		}
	}
	return groups
}

// insertByFirstMember puts group into ready, which holds groups in the caller
// order of their first members.
func insertByFirstMember(ready []int, group int, groups [][]int) []int {
	at, _ := slices.BinarySearchFunc(ready, groups[group][0], func(held, first int) int {
		return groups[held][0] - first
	})
	return slices.Insert(ready, at, group)
}
