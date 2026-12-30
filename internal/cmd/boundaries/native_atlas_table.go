package main

import (
	"slices"
	"strings"

	"golang.org/x/tools/go/packages"
)

// nativeProgramRoots are the programs Ptah ships apart from ptah-compat: the
// native CLI and the language server. Each must load, so a rename that moved
// one out of the corpus cannot leave the rule measuring nothing.
var nativeProgramRoots = []string{"cmd/ptah", "cmd/ptah-ls"}

// atlasCheckTable is the package that maps Ptah rule names to Atlas check
// codes. Native code names a lint rule by its name alone (stokaro/ptah#6393),
// so the table belongs to the compatibility surface and the documentation
// generator.
const atlasCheckTable = "internal/atlascodes"

// nativeAtlasTableLinks reports each package a native program links that
// imports the Atlas check table, once per importer.
//
// The finding names the importer rather than the program, because the
// importer is what has to change: a native program reaches the table only
// through a package of its closure that imports it. A package outside every
// native closure, such as internal/cli/atlas, may import the table freely.
func nativeAtlasTableLinks(pkg *packages.Package) []finding {
	self := relative(pkg.PkgPath)
	if !slices.Contains(nativeProgramRoots, self) {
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
			if relative(path) == atlasCheckTable {
				found = append(found, finding{
					Package: relative(dependency.PkgPath),
					Detail:  "imports " + atlasCheckTable + ", which " + self + " links",
				})
			}
			visit(imported)
		}
	}
	visit(pkg)
	return found
}

// atlasCLIImports covers packages outside both native import graphs too.
// The command owns the adapter. The reference generator constructs both
// command trees to describe what the compatibility policy exposes.
func atlasCLIImports(pkg *packages.Package) []finding {
	adapter := func(path string) bool {
		return path == "internal/cli/atlas" || strings.HasPrefix(path, "internal/cli/atlas/")
	}
	return importEdges(pkg, func(path string) bool {
		return !adapter(path) && path != "cmd/ptah-compat" && path != "internal/cmdrefviews"
	}, adapter)
}
