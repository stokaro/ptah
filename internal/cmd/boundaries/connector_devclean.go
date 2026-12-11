package main

import (
	"strings"

	"golang.org/x/tools/go/packages"
)

// connectorRoot holds the database connectors. ptah.run/dbschema, a package of
// the stable embedder API, links them, so what a connector links reaches every
// embedder.
const connectorRoot = "internal/connector/"

// devcleanRoot holds the disposable-database cleanup and the replay guards.
// A guard may use a connector; a connector that links a guard links the replay
// feature into the embedder API, and closes an import cycle the moment the
// guard reuses the connector.
const devcleanRoot = "internal/devclean/"

// connectorDevcleanLinks reports each package a connector links that imports
// a package under internal/devclean/, once per connector and importer.
//
// The rule follows the whole import graph rather than the connector's own
// imports, since a connector that reaches a guard through a helper package
// links it as surely. The finding names the importer, because that is the
// package to change, and the connector that links it.
func connectorDevcleanLinks(pkg *packages.Package) []finding {
	self := relative(pkg.PkgPath)
	if !strings.HasPrefix(self, connectorRoot) && self+"/" != connectorRoot {
		return nil
	}
	var found []finding
	visited := make(map[string]bool)
	var visit func(*packages.Package)
	visit = func(dependency *packages.Package) {
		if visited[dependency.PkgPath] {
			return
		}
		visited[dependency.PkgPath] = true
		for path, imported := range dependency.Imports {
			if target := relative(path); strings.HasPrefix(target, devcleanRoot) {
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
