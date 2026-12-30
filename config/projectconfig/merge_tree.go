package projectconfig

import (
	"fmt"
	"regexp"

	"github.com/hashicorp/hcl/v2/hclsyntax"
)

// MergeTreeDiffConfig holds the execution scope and mutation choices of a
// labeled diff. Empty settings leave DDL local and avoid indexing old parts.
type MergeTreeDiffConfig struct {
	// Cluster is the cluster name or server macro to which DDL is distributed.
	Cluster string
	// MaterializeIndex asks the plan to build new skip indexes on existing parts.
	MaterializeIndex ConfigBool
}

func atlasDialectDiffPolicyStructures() map[string]atlasBlockStructure {
	blocks := atlasDiffPolicyStructures()
	blocks["cluster"] = atlasBlockStructure{body: atlasBodyStructure{attributes: []string{"name"}}}
	return blocks
}

var clusterName = regexp.MustCompile(`^(?:[a-zA-Z0-9_][a-zA-Z0-9_.-]*|\{[a-zA-Z_][a-zA-Z0-9_]*\})$`)

func (p atlasParser) parseDiffCluster(block *hclsyntax.Block) (string, error) {
	attr := block.Body.Attributes["name"]
	if attr == nil || len(block.Body.Attributes) != 1 || len(block.Body.Blocks) != 0 || len(block.Labels) != 0 {
		return "", fmt.Errorf("%w: cluster requires only a name attribute", unsupportedBlock(block))
	}
	name, err := p.nonEmptyStringAttr("name", attr)
	if err != nil {
		return "", err
	}
	if !clusterName.MatchString(name) {
		return "", fmt.Errorf("%w: expected a cluster name or a server macro such as {cluster}", unsupportedAttr("name", attr))
	}
	return name, nil
}
