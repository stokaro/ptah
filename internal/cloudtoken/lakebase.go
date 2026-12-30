package cloudtoken

import (
	"context"
	"encoding/json"
	"errors"
	"regexp"
	"strings"
	"time"

	"ptah.run/internal/execpolicy"
	"ptah.run/internal/processcapture"
)

var lakebaseEndpoint = regexp.MustCompile(`^projects/[a-zA-Z0-9_-]+/branches/[a-zA-Z0-9_-]+/endpoints/[a-zA-Z0-9_-]+$`)

// LakebaseToken asks the Databricks CLI to use its unified authentication
// settings. Only an endpoint resource path can occupy the positional argument.
func LakebaseToken(ctx context.Context, endpoint, profile string) (string, error) {
	if !lakebaseEndpoint.MatchString(endpoint) {
		return "", errors.New("expected a Lakebase endpoint of the form projects/PROJECT/branches/BRANCH/endpoints/ENDPOINT")
	}
	output, err := databricksJSON(ctx, profile, "postgres", "generate-database-credential", endpoint)
	if err != nil {
		return "", err
	}
	var response struct {
		Token string `json:"token"`
	}
	if json.Unmarshal(output, &response) != nil || strings.TrimSpace(response.Token) == "" {
		return "", errors.New("Databricks CLI returned no usable Lakebase token")
	}
	return response.Token, nil
}

// The Databricks CLI may write credentials to either stream. Return only
// successful JSON output to the token decoder.
func databricksJSON(ctx context.Context, profile, group, operation, resource string) ([]byte, error) {
	args := []string{"databricks", group, operation, resource, "-o", "json"}
	if profile != "" {
		args = append(args, "--profile", profile)
	}
	result, err := processcapture.Run(ctx, processcapture.Command{
		Origin: "atlas.hcl data databricks_lakebase_token", Args: args,
		Timeout: time.Minute, MaxStdout: 1 << 20,
	})
	if err != nil {
		if errors.Is(err, execpolicy.ErrRefused) {
			return nil, err
		}
		if ctx != nil && ctx.Err() != nil {
			return nil, ctx.Err()
		}
		return nil, errors.New("Databricks CLI could not generate a Lakebase credential. Check the CLI installation, endpoint and authentication profile")
	}
	return result.Stdout, nil
}
