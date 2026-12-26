package schemaartifact

import (
	"errors"
	"fmt"
	"io/fs"
	"slices"
	"strings"

	"github.com/hashicorp/hcl/v2"
	"github.com/hashicorp/hcl/v2/hclsyntax"
	"github.com/zclconf/go-cty/cty"

	"ptah.run/core/platform"
	"ptah.run/internal/chsecret"
)

// errSecret is the reason a schema whose text holds a credential is refused:
// everyone who can pull the artifact could read it, and an artifact is addressed
// by its digest, so a moved tag does not take it back.
var errSecret = errors.New("schema artifact cannot contain a credential")

// refuseSecrets refuses a snapshot that carries a literal secret in the engine
// or the settings of a ClickHouse table, in the query of a ClickHouse view, or
// in the release checks of a ClickHouse schema. It reads the text that would be
// published rather than the model, so a field that a renderer adds is read too.
// The error names the block and never repeats the secret.
//
// The calls that carry the secret are ClickHouse's own, and another engine may
// have a table called settings or a function called remote, so the queries of a
// schema of another engine are not searched. dialect is the one the caller read
// the schema with, or "".
func refuseSecrets(snapshot fs.FS, checks []byte, dialect string) error {
	source, err := fs.ReadFile(snapshot, FileName)
	if err != nil {
		return fmt.Errorf("read canonical schema HCL: %w", err)
	}
	file, diagnostics := hclsyntax.ParseConfig(source, FileName, hcl.InitialPos)
	if diagnostics.HasErrors() {
		return fmt.Errorf("read canonical schema HCL: %w", diagnostics)
	}
	blocks := file.Body.(*hclsyntax.Body).Blocks
	queries := holdsClickHouse(blocks, dialect)
	for _, block := range blocks {
		if place := secretIn(block, queries); place != "" {
			return refusedSecret(place, strings.Join(append([]string{block.Type}, quoted(block.Labels)...), " "))
		}
	}
	if !queries {
		return nil
	}
	if place := chsecret.Find(string(checks)); place != "" {
		return refusedSecret(place, "the release checks")
	}
	return nil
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

func refusedSecret(place, owner string) error {
	return fmt.Errorf("%w: %s in %s holds one; %s", errSecret, place, owner, chsecret.Hint)
}

func quoted(labels []string) []string {
	result := make([]string, 0, len(labels))
	for _, label := range labels {
		result = append(result, fmt.Sprintf("%q", label))
	}
	return result
}

// secretIn returns the first place in block that holds a secret, or "": in the
// engine of a table, in what the table says for ClickHouse, and, when queries is
// true, in the query of a view.
func secretIn(block *hclsyntax.Block, queries bool) string {
	switch block.Type {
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
		if queries {
			return chsecret.Find(textOf(block.Body.Attributes["as"]))
		}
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
