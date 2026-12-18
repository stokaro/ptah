// Package main exercises schema validation through an independent provider.
// It refuses a table named "invalid" the way a provider whose validation runs
// its table creation rules does: the diagnostic names the table in its object,
// and its message is the reason alone. It serves session locks, so a schema
// apply reaches the comparison that runs the validation.
package main

import (
	"context"
	"fmt"
	"os"
	"slices"
	"strconv"

	"example.com/ptah-fixture-provider/backend"

	protocol "ptah.run/provider-sdk/protocol/experimental"
	"ptah.run/provider-sdk/provider"
	"ptah.run/provider-sdk/runtime"
)

func main() {
	if path := os.Getenv("PTAH_FIXTURE_PID_FILE"); path != "" {
		if err := os.WriteFile(path, []byte(strconv.Itoa(os.Getpid())), 0o600); err != nil { // #nosec G703 -- the host selects this fixture PID file in its private test directory
			fmt.Fprintln(os.Stderr, err)
			os.Exit(1)
		}
	}
	description := backend.Description()
	description.SemanticIdentity += "-schema-validation"
	description.Features = append(description.Features, provider.ValidateSchemaFeature, provider.LocksFeature)
	engine := description.Engines[0]
	engine.Features = slices.DeleteFunc(engine.Features, func(feature string) bool { return feature == provider.CommonTableIdentityFeature })
	engine.Features = append(engine.Features, provider.ValidateSchemaFeature, provider.LocksFeature)
	owner := &validator{Provider: &backend.Provider{}}
	if err := runtime.Serve(runtime.Server{
		Description:     description,
		Sessions:        owner,
		Inspector:       owner,
		Renderer:        owner,
		Executor:        owner,
		SQLAnalyzer:     owner,
		ValueNormalizer: owner,
		SourceDecoder:   owner,
		ValueConverter:  owner,
		SchemaValidator: owner,
		Locks:           owner,
	}); err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
}

type validator struct{ *backend.Provider }

func (*validator) ValidateSchema(ctx context.Context, request *protocol.ValidateSchemaRequest) (*protocol.SchemaValidation, error) {
	result := &protocol.SchemaValidation{Complete: true}
	for _, input := range request.Tables {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		table := input.Declaration
		switch table.Name {
		case "records":
			if len(table.Columns) != 1 || table.Columns[0].Comment != "retained" ||
				len(request.Namespaces) != 1 || request.Namespaces[0].Comment != "namespace comment" ||
				len(request.NotDescribed) != 1 || request.NotDescribed[0].Kind != "role" ||
				!slices.Equal(request.Dependencies["records"].GetTables(), []string{"parent"}) {
				return nil, fmt.Errorf("incomplete schema capture")
			}
			if request.NoSkipped {
				result.Diagnostics = append(result.Diagnostics, &protocol.SchemaDiagnostic{Code: protocol.SchemaDiagnostic_OMITTED_DECLARATION, Kind: "comment", Object: "records", Message: "Fixture does not store comments"})
			}
		case "invalid":
			result.Diagnostics = append(result.Diagnostics, &protocol.SchemaDiagnostic{Code: protocol.SchemaDiagnostic_UNSUPPORTED_FEATURE, Kind: "table", Object: table.Name, Feature: "fixture", Message: "Fixture refuses this declaration"})
		case "malformed":
			result.Diagnostics = append(result.Diagnostics, nil)
		}
	}
	return result, nil
}
