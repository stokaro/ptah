package chsecret

import (
	"fmt"
	"slices"
	"strings"

	"github.com/hashicorp/hcl/v2"
	"github.com/hashicorp/hcl/v2/hclsyntax"
	"github.com/zclconf/go-cty/cty"

	"ptah.run/core/platform"
)

// FindInSchema returns the first literal secret in a published schema: its
// place, as [Find] names one, and the owner it stands in, such as `table "q"`.
// Both are "" when it finds none, and neither repeats the secret.
//
// source is the canonical HCL of the schema, and checks its release checks. It
// reads the text that would be published rather than the model, so a field that
// a renderer adds is read too: the engine and the settings of a ClickHouse
// table, the query of a ClickHouse view, and the checks of a ClickHouse schema.
//
// The calls that carry the secret are ClickHouse's own, and another engine may
// have a table called settings or a function called remote, so the queries of a
// schema of another engine are not searched. dialect is the one the caller read
// the schema with, or "".
func FindInSchema(source, checks []byte, dialect string) (place, owner string, err error) {
	file, diagnostics := hclsyntax.ParseConfig(source, "schema.hcl", hcl.InitialPos)
	if diagnostics.HasErrors() {
		return "", "", fmt.Errorf("read canonical schema HCL: %w", diagnostics)
	}
	blocks := file.Body.(*hclsyntax.Body).Blocks
	queries := holdsClickHouse(blocks, dialect)
	for _, block := range blocks {
		if block.Type != "table" && !queries {
			continue
		}
		if place := secretIn(block); place != "" {
			return place, strings.Join(append([]string{block.Type}, quoted(block.Labels)...), " "), nil
		}
	}
	if !queries {
		return "", "", nil
	}
	if place := Find(string(checks)); place != "" {
		return place, "the release checks", nil
	}
	return "", "", nil
}

// holdsClickHouse reports a schema of ClickHouse: one read as ClickHouse, and
// where the caller names no dialect, one with a table that ClickHouse alone
// takes, or with no table that could tell.
func holdsClickHouse(blocks hclsyntax.Blocks, dialect string) bool {
	if dialect != "" {
		return platform.NormalizeDialect(dialect) == platform.ClickHouse
	}
	isTable := func(block *hclsyntax.Block) bool { return block.Type == "table" }
	return !slices.ContainsFunc(blocks, isTable) || slices.ContainsFunc(blocks, func(block *hclsyntax.Block) bool {
		engine := textOf(block.Body.Attributes["engine"])
		return isTable(block) && (strings.Contains(engine, "(") || strings.HasSuffix(engine, "MergeTree") ||
			slices.ContainsFunc(block.Body.Blocks, isClickHouse))
	})
}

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
// view.
func secretIn(block *hclsyntax.Block) string {
	switch block.Type {
	case "table":
		if place := Find(textOf(block.Body.Attributes["engine"])); place != "" {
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
		return Find(textOf(block.Body.Attributes["as"]))
	}
	return ""
}

// secretInOverride reads one override of a table for ClickHouse: the engine, the
// settings, or another clause such as the sorting key, which holds no secret.
func secretInOverride(override *hclsyntax.Block) string {
	value := textOf(override.Body.Attributes["value"])
	switch strings.Join(override.Labels, " ") {
	case "engine":
		return Find(value)
	case "settings":
		return FindSettings(value)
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
