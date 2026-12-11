package main

import (
	"strings"

	"golang.org/x/tools/go/packages"
)

// connectorRoot holds the database connectors. ptah.run/dbschema, a package of
// the stable embedder API, links them, so what a connector links reaches every
// embedder.
const connectorRoot = "internal/connector"

// devcleanRoot holds the disposable-database cleanup and the replay guards.
// A guard may use a connector; a connector that links a guard links the replay
// feature into the embedder API, and closes an import cycle the moment the
// guard reuses the connector.
const devcleanRoot = "internal/devclean"

// connectorDevcleanLinks reports each package a connector links that imports
// internal/devclean or a package below it, once per connector and importer.
//
// The rule follows the whole import graph rather than the connector's own
// imports, since a connector that reaches a guard through a helper package
// links it as surely.
func connectorDevcleanLinks(pkg *packages.Package) []finding {
	if !within(connectorRoot)(relative(pkg.PkgPath)) {
		return nil
	}
	return linkFindings(pkg, within(devcleanRoot))
}

// within matches root and every package below it, and no package that only
// shares root's spelling as a prefix, such as internal/devcleanup beside
// internal/devclean.
func within(root string) func(string) bool {
	return func(rel string) bool { return rel == root || strings.HasPrefix(rel, root+"/") }
}

// linkFindings reports each package pkg links, pkg included, that imports a
// package forbidden reports, once per importer and import. It does not follow
// a forbidden package's own imports, since the import that reaches it is the
// one to remove.
//
// The finding names the importer, because that is the package to change. An
// importer other than pkg is named with the package that links it, so a
// helper package two rules reach reads as two findings of one shape.
func linkFindings(pkg *packages.Package, forbidden func(string) bool) []finding {
	self := relative(pkg.PkgPath)
	var found []finding
	visited := make(map[string]bool)
	var visit func(*packages.Package)
	visit = func(dependency *packages.Package) {
		if visited[dependency.PkgPath] {
			return
		}
		visited[dependency.PkgPath] = true
		for path, imported := range dependency.Imports {
			if target := relative(path); target != "" && forbidden(target) {
				detail := "imports " + target
				if dependency != pkg {
					detail += ", which " + self + " links"
				}
				found = append(found, finding{Package: relative(dependency.PkgPath), Detail: detail})
				continue
			}
			visit(imported)
		}
	}
	visit(pkg)
	return found
}
