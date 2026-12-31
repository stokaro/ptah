package modelast_test

import (
	goast "go/ast"
	"go/parser"
	"go/token"
	"path/filepath"
	"strconv"
	"strings"
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/internal/sourceguard"
)

func TestCollectDatabaseRemainsACompatibilitySeam(t *testing.T) {
	t.Parallel()
	c := qt.New(t)
	c.Assert(collectDatabaseCallers(c), qt.DeepEquals, []string{"atlascompat/atlascompat.go"})
}

func collectDatabaseCallers(c *qt.C) []string {
	root, err := sourceguard.Root()
	c.Assert(err, qt.IsNil)
	var callers []string
	paths, err := sourceguard.GoFiles(root)
	c.Assert(err, qt.IsNil)
	for _, relative := range paths {
		path := filepath.Join(root, filepath.FromSlash(relative))
		callers = append(callers, collectDatabaseCallersInFile(c, root, path)...)
	}
	return callers
}

func collectDatabaseCallersInFile(c *qt.C, root, path string) []string {
	c.Helper()
	var callers []string
	err := func() error {
		if !strings.HasSuffix(path, ".go") || strings.HasSuffix(path, "_test.go") {
			return nil
		}

		file, err := parser.ParseFile(token.NewFileSet(), path, nil, parser.ImportsOnly)
		if err != nil {
			return err
		}
		packageName := ""
		for _, spec := range file.Imports {
			importPath, err := strconv.Unquote(spec.Path.Value)
			if err != nil {
				return err
			}
			if importPath != "ptah.run/internal/modelast" {
				continue
			}
			packageName = "modelast"
			if spec.Name != nil {
				packageName = spec.Name.Name
			}
		}
		if packageName == "" {
			return nil
		}

		file, err = parser.ParseFile(token.NewFileSet(), path, nil, 0)
		if err != nil {
			return err
		}
		goast.Inspect(file, func(node goast.Node) bool {
			selector, ok := node.(*goast.SelectorExpr)
			if !ok || selector.Sel.Name != "CollectDatabase" {
				return true
			}
			identifier, ok := selector.X.(*goast.Ident)
			if ok && identifier.Name == packageName {
				relative, relErr := filepath.Rel(root, path)
				c.Assert(relErr, qt.IsNil)
				callers = append(callers, filepath.ToSlash(relative))
			}
			return true
		})
		return nil
	}()
	c.Assert(err, qt.IsNil)
	return callers
}
