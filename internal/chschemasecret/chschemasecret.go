// Package chschemasecret finds the secrets of ClickHouse integrations in the
// canonical HCL of a schema that is about to be published. It knows which blocks
// of the document hold ClickHouse SQL, and [ptah.run/internal/chsecret] reads
// that SQL. It is a package of its own because it links an HCL parser, which the
// planner and the comparison, the other callers of chsecret, may not.
package chschemasecret

import (
	"fmt"
	"regexp"
	"slices"
	"strings"

	"github.com/hashicorp/hcl/v2"
	"github.com/hashicorp/hcl/v2/hclsyntax"
	"github.com/zclconf/go-cty/cty"

	"ptah.run/core/platform"
	"ptah.run/internal/chengine"
	"ptah.run/internal/chsecret"
)

// Find returns the first literal secret in a published schema: its
// place, as [chsecret.Find] names one, and the owner it stands in, such as `table "q"`.
// Both are "" when it finds none, and neither repeats the secret.
//
// source is the canonical HCL of the schema, and checks its release checks. It
// reads the text that would be published rather than the model, so a field that
// a renderer adds is read too: the engine of a database, the engine and the settings of a ClickHouse
// table, the query of a ClickHouse view, and the checks of a ClickHouse schema.
//
// The calls that carry the secret are ClickHouse's own, and another engine may
// have a table called settings or a function called remote, so the queries of a
// schema of another engine are not searched. dialect is the one the caller read
// the schema with, or "", and then the engines of the tables tell.
func Find(source, checks []byte, dialect string) (place, owner string, err error) {
	file, diagnostics := hclsyntax.ParseConfig(source, "schema.hcl", hcl.InitialPos)
	if diagnostics.HasErrors() {
		return "", "", fmt.Errorf("read canonical schema HCL: %w", diagnostics)
	}
	blocks := file.Body.(*hclsyntax.Body).Blocks
	search := querySearch(blocks, dialect)
	for _, block := range blocks {
		if place := secretIn(block, search); place != "" {
			return place, strings.Join(append([]string{block.Type}, quoted(block.Labels)...), " "), nil
		}
	}
	if place := search(string(checks)); place != "" {
		return place, "the release checks", nil
	}
	return "", "", nil
}

// sharedEngines are the engines of ClickHouse that MySQL or MariaDB have under
// the same name.
var sharedEngines = []string{"memory", "merge", "s3"}

// querySearch is how the queries of a schema are searched: [chsecret.Find] for one of
// ClickHouse, which is one read as ClickHouse, one with a table of an engine
// that ClickHouse alone has, or one with no table that could tell. A schema with
// only a table such as `engine = Memory` may be of MySQL, so there a call counts
// where a query names a table, and MySQL has no function that stands there and
// takes a credential. The queries of any other schema are not searched.
func querySearch(blocks hclsyntax.Blocks, dialect string) func(sql string) string {
	none := func(string) string { return "" }
	if dialect != "" {
		if platform.NormalizeDialect(dialect) == platform.ClickHouse {
			return chsecret.Find
		}
		return none
	}
	search, tables := none, 0
	for _, block := range blocks {
		if block.Type != "table" {
			continue
		}
		tables++
		engine := textOf(block.Body.Attributes["engine"])
		name := engineName.FindString(engine)
		switch {
		case slices.ContainsFunc(block.Body.Blocks, isClickHouse), strings.Contains(engine, "("),
			chengine.IsEngine(name) && !slices.Contains(sharedEngines, strings.ToLower(name)):
			return chsecret.Find
		case chengine.IsEngine(name):
			search = chsecret.FindTableFunction
		}
	}
	if tables == 0 {
		return chsecret.Find
	}
	return search
}

// engineName is the name an engine starts with, before its clauses.
var engineName = regexp.MustCompile(`\w+`)

// isClickHouse reports the block of a table that holds what ClickHouse alone
// reads.
func isClickHouse(block *hclsyntax.Block) bool {
	return block.Type == "platform" && slices.Equal(block.Labels, []string{platform.ClickHouse})
}

func quoted(labels []string) []string {
	result := make([]string, 0, len(labels))
	for _, label := range labels {
		result = append(result, fmt.Sprintf("%q", label))
	}
	return result
}

// secretIn returns the first place in block that holds a secret, or "": in the
// engine of a table, in what the table says for ClickHouse, or in the query of a
// view or the engine of a database, which search reads.
func secretIn(block *hclsyntax.Block, search func(sql string) string) string {
	switch block.Type {
	case "schema":
		return search(textOf(block.Body.Attributes["engine"]))
	case "table":
		if place := chsecret.Find(textOf(block.Body.Attributes["engine"])); place != "" {
			return place
		}
		for _, nested := range block.Body.Blocks {
			if !isClickHouse(nested) {
				continue
			}
			for _, override := range nested.Body.Blocks {
				if place := secretInOverride(override); place != "" {
					return place
				}
			}
		}
	case "view", "materialized":
		return search(textOf(block.Body.Attributes["as"]))
	}
	return ""
}

// secretInOverride reads one override of a table for ClickHouse: the engine, the
// settings, or another clause such as the sorting key, which holds no secret.
func secretInOverride(override *hclsyntax.Block) string {
	value := textOf(override.Body.Attributes["value"])
	switch strings.Join(override.Labels, " ") {
	case "engine":
		return chsecret.Find(value)
	case "settings":
		return chsecret.FindSettings(value)
	}
	return ""
}

// textOf is the string attribute gives, or "" for one that gives none. An
// expression that needs a variable, such as a reference to another block, has no
// value here and holds no literal of its own.
func textOf(attribute *hclsyntax.Attribute) string {
	if attribute == nil {
		return ""
	}
	value, diagnostics := attribute.Expr.Value(nil)
	if diagnostics.HasErrors() || value.IsNull() || !value.IsKnown() || value.Type() != cty.String {
		return ""
	}
	return value.AsString()
}
