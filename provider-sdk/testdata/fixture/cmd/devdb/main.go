// Package main serves the fixture's dev databases through an independent
// process: provisioning, cleanup, the replay guard, realms and statement
// timeouts. FIXTURE_DEV_ENGINE=bare serves an engine that declares none of
// the cleanup, the guard and realms, which the provider still declares, and
// any other value serves the engine under that name, as the provider
// FIXTURE_DEV_PROVIDER_ID names when it is set. FIXTURE_RELEASE_LINES=linked
// declares the engine as one linked into the provider, which certifies its
// line by the version it links. FIXTURE_DEV_TRUST=undeclared serves the
// provider as one built before contract 25.43, which declares no trust in
// replayed SQL, and FIXTURE_TRUST_LOG names a file the provider records the
// trust of each session and guard request in. Where FIXTURE_NOT_DESCRIBED
// names a kind, the engine declares it and every read records it as not
// described, with the reason FIXTURE_NOT_DESCRIBED_REASON names, or
// unsupported, and the provenance FIXTURE_NOT_DESCRIBED_PROVENANCE names, or
// derived-from-target. FIXTURE_NOT_DESCRIBED_READS=none declares the kind and
// records it on no read, so what a document says about the kind comes from the
// document alone. FIXTURE_HISTORY_RESERVATION=models reserves the revision
// storage on the engine's observed models as well as on tables, as the YDB
// provider reserves its storage on each of its native kinds.
// FIXTURE_SERVER_SCAN=supported declares a server whose vulnerabilities a scan
// can assess, with the version FIXTURE_SERVER_VERSION names and the reviewed
// snapshot in the file FIXTURE_ADVISORY_SNAPSHOT names, when they are set, and
// FIXTURE_SERVER_SCAN=not-applicable declares an engine without a server.
package main

import (
	"cmp"
	"fmt"
	"os"
	"strconv"

	"example.com/ptah-fixture-provider/devdb"
	"example.com/ptah-fixture-provider/statements"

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
	dir := os.Getenv("FIXTURE_DEV_DIR")
	if dir == "" {
		dir = os.TempDir()
	}
	owner := &devdb.Provider{Dir: dir}
	description := devdb.Description()
	switch engine := os.Getenv("FIXTURE_DEV_ENGINE"); engine {
	case "":
	case "bare":
		description = devdb.BareDescription()
	default:
		// The engine serves under the name of an engine Ptah builds in, as
		// a provider that replaces a built-in engine does, with the identity
		// of the provider the catalog lists for it.
		owner.Engine = engine
		description.SemanticIdentity += "-" + engine
		description.Engines[0].Id = engine
		if id := os.Getenv("FIXTURE_DEV_PROVIDER_ID"); id != "" {
			description.ProviderId = id
		}
	}
	if os.Getenv("FIXTURE_DEV_TRUST") == "undeclared" {
		description = devdb.UntrustingDescription()
	}
	if kind := os.Getenv("FIXTURE_NOT_DESCRIBED"); kind != "" {
		records := []*protocol.SchemaCoverageLimit{{Kind: kind,
			Reason:     cmp.Or(os.Getenv("FIXTURE_NOT_DESCRIBED_REASON"), "unsupported"),
			Provenance: cmp.Or(os.Getenv("FIXTURE_NOT_DESCRIBED_PROVENANCE"), "derived-from-target")}}
		devdb.DeclareNotDescribed(description, records)
		if os.Getenv("FIXTURE_NOT_DESCRIBED_READS") != "none" {
			owner.NotDescribed = records
		}
	}
	if os.Getenv("FIXTURE_HISTORY_RESERVATION") == "models" {
		owner.ReservedModels = devdb.ObservedModels(description)
	}
	if os.Getenv("FIXTURE_RELEASE_LINES") == "linked" {
		description.Features = append(description.Features, provider.LinkedReleaseLinesFeature)
		engine := description.Engines[0]
		engine.Features = append(engine.Features, provider.LinkedReleaseLinesFeature)
		engine.ReleaseLines = []*protocol.ReleaseLine{
			{Line: "3.0", Support: protocol.ReleaseLine_CERTIFIED, Linked: "3.0.1", Note: "The fixture's tests run the SQLite it links"},
			{Line: "2.0", Support: protocol.ReleaseLine_BEST_EFFORT, Unprobed: "the fixture links 3.0"},
		}
	}
	if err := declareServerScan(description, os.Getenv("FIXTURE_SERVER_SCAN"), os.Getenv("FIXTURE_ADVISORY_SNAPSHOT")); err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
	owner.ServerVersion = os.Getenv("FIXTURE_SERVER_VERSION")
	err := runtime.Serve(runtime.Server{
		Description: description, Sessions: owner, Inspector: owner, Renderer: owner, Executor: owner, Transactions: owner, History: owner, Locks: owner,
		SQLAnalyzer: owner, ValueNormalizer: owner, SourceDecoder: owner, ValueConverter: owner,
		DevProvisioner: owner, DevCleaner: owner, ReplayGuard: owner, Statements: &statements.Service{Sessions: owner},
	})
	if err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
}

// declareServerScan states what a vulnerability scan of the engine can do: scan
// is supported, not-applicable or empty, and snapshot names a file with the
// provider's reviewed advisories, or is empty for none.
func declareServerScan(description *protocol.Description, scan, snapshot string) error {
	features := map[string]string{"supported": provider.VulnerabilityScanFeature, "not-applicable": provider.VulnerabilityScanNotApplicableFeature}
	feature, listed := features[scan]
	if !listed {
		return nil
	}
	engine := description.Engines[0]
	description.SemanticIdentity += "-scan-" + scan
	description.Features, engine.Features = append(description.Features, feature), append(engine.Features, feature)
	if snapshot == "" {
		return nil
	}
	data, err := os.ReadFile(snapshot) // #nosec G304 G703 -- the host test names this snapshot in its private directory
	if err != nil {
		return err
	}
	description.Features = append(description.Features, provider.SecurityAdvisorySnapshotFeature)
	engine.Features = append(engine.Features, provider.SecurityAdvisorySnapshotFeature)
	engine.AdvisorySnapshotJson = data
	return nil
}
