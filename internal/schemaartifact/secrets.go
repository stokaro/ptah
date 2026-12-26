package schemaartifact

import (
	"errors"
	"fmt"
	"maps"
	"slices"
	"strings"

	"github.com/hashicorp/hcl/v2"
	"github.com/hashicorp/hcl/v2/hclsyntax"
	"github.com/zclconf/go-cty/cty"

	"ptah.run/internal/chsecret"
)

// errSecret is the reason a schema whose text holds a credential is refused:
// everyone who can pull the artifact could read it, and an artifact is addressed
// by its digest, so a moved tag does not take it back.
var errSecret = errors.New("schema artifact cannot contain a credential")

// refuseSecrets refuses a snapshot that carries a literal secret in the text of
// a declaration. It reads the text that would be published rather than the
// model, so a field that a renderer adds is read too. The error names the
// block and never repeats the secret.
func refuseSecrets(snapshot, checks []byte) error {
	file, diagnostics := hclsyntax.ParseConfig(snapshot, FileName, hcl.InitialPos)
	if diagnostics.HasErrors() {
		return fmt.Errorf("read canonical schema HCL: %w", diagnostics)
	}
	for _, block := range file.Body.(*hclsyntax.Body).Blocks {
		if place := secretIn(block); place != "" {
			return refusedSecret(place, strings.Join(append([]string{block.Type}, quoted(block.Labels)...), " "))
		}
	}
	if place := chsecret.Find(string(checks)); place != "" {
		return refusedSecret(place, "the release checks")
	}
	return nil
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

// secretIn returns the first place in block, or in a block inside it, that holds
// a secret, or "". Attributes are read in the order of their names.
func secretIn(block *hclsyntax.Block) string {
	find := chsecret.Find
	if block.Type == "override" && slices.Equal(block.Labels, []string{"settings"}) {
		find = chsecret.FindSettings
	}
	body := block.Body
	for _, name := range slices.Sorted(maps.Keys(body.Attributes)) {
		// An expression that needs a variable, such as a reference to another
		// block, has no value here and holds no literal of its own.
		value, diagnostics := body.Attributes[name].Expr.Value(nil)
		if diagnostics.HasErrors() {
			continue
		}
		if place := secretInValue(value, find); place != "" {
			return place
		}
	}
	for _, nested := range body.Blocks {
		if place := secretIn(nested); place != "" {
			return place
		}
	}
	return ""
}

func secretInValue(value cty.Value, find func(string) string) string {
	switch {
	case value.IsNull() || !value.IsKnown():
		return ""
	case value.Type() == cty.String:
		return find(value.AsString())
	case value.CanIterateElements():
		for _, element := range value.AsValueSlice() {
			if place := secretInValue(element, find); place != "" {
				return place
			}
		}
	}
	return ""
}
