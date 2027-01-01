// Package fuzzseed collects fuzzing seeds from inputs that the tests already
// hold. A reader's tests write hundreds of documents as string literals, and a
// fuzzer that starts from them reaches the grammar behind the first keyword.
package fuzzseed

import (
	"fmt"
	"go/ast"
	"go/parser"
	"go/token"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"testing"
)

// Literals returns the string literals of the _test.go files in dir that
// contain every one of the given substrings, sorted and without repeats. The
// comparison ignores letter case. It fails when it finds none, so that a moved
// directory does not leave a target without seeds.
func Literals(dir string, containing ...string) ([]string, error) {
	files, err := filepath.Glob(filepath.Join(dir, "*_test.go"))
	if err != nil {
		return nil, err
	}
	var literals []string
	for _, name := range files {
		file, err := parser.ParseFile(token.NewFileSet(), name, nil, parser.SkipObjectResolution)
		if err != nil {
			return nil, err
		}
		ast.Inspect(file, func(node ast.Node) bool {
			literal, ok := node.(*ast.BasicLit)
			if !ok || literal.Kind != token.STRING {
				return true
			}
			text, err := strconv.Unquote(literal.Value)
			if err == nil && containsAll(text, containing) {
				literals = append(literals, text)
			}
			return true
		})
	}
	if len(literals) == 0 {
		return nil, fmt.Errorf("no test file in %s holds a string literal with %q", dir, containing)
	}
	slices.Sort(literals)
	return slices.Compact(literals), nil
}

// maxSeeds is the most seeds a target starts from. go test runs every seed
// before it changes one, and counts that time against -fuzztime, so with
// thousands of them a short run ends before it fuzzes.
const maxSeeds = 300

// MustLiterals is [Literals] for a fuzz target, thinned out evenly to a number
// of seeds that a short run gets through. It ends the test when it finds none.
func MustLiterals(tb testing.TB, dir string, containing ...string) []string {
	tb.Helper()
	literals, err := Literals(dir, containing...)
	if err != nil {
		tb.Fatal(err)
	}
	return thinned(literals, maxSeeds)
}

// thinned returns at most limit of the values, taken at even distances.
func thinned(values []string, limit int) []string {
	if len(values) <= limit {
		return values
	}
	kept := make([]string, limit)
	for i := range kept {
		kept[i] = values[i*len(values)/limit]
	}
	return kept
}

func containsAll(text string, parts []string) bool {
	folded := strings.ToLower(text)
	for _, part := range parts {
		if !strings.Contains(folded, strings.ToLower(part)) {
			return false
		}
	}
	return true
}
