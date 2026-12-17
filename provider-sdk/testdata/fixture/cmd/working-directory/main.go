// Package main serves the fixture from a working directory of its own, so a
// host test can tell that directory from the host's. The program requires
// --config, a file it reads relative to its working directory and whose text
// ends its semantic identity, and it opens fixture://./<file>, a relative
// database address, against the address base directory the host sends.
package main

import (
	"context"
	"flag"
	"fmt"
	"net/url"
	"os"
	"path/filepath"
	"strconv"
	"strings"

	"example.com/ptah-fixture-provider/backend"
	"google.golang.org/protobuf/proto"

	protocol "ptah.run/provider-sdk/protocol/experimental"
	"ptah.run/provider-sdk/provider"
	"ptah.run/provider-sdk/runtime"
)

func main() {
	if path := os.Getenv("PTAH_FIXTURE_PID_FILE"); path != "" {
		if err := os.WriteFile(path, []byte(strconv.Itoa(os.Getpid())), 0o600); err != nil { // #nosec G703 -- the host explicitly selects this fixture PID file in its private test directory
			fmt.Fprintln(os.Stderr, err)
			os.Exit(1)
		}
	}
	flags := flag.NewFlagSet("working-directory", flag.ContinueOnError)
	config := flags.String("config", "", "configuration file, relative to the working directory")
	if err := flags.Parse(os.Args[1:]); err != nil || *config == "" {
		fmt.Fprintln(os.Stderr, "the working-directory fixture requires --config")
		os.Exit(2)
	}
	data, err := os.ReadFile(*config) // #nosec G304 G703 -- the fixture reads the file its manifest entry names
	if err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
	description := backend.Description()
	description.SemanticIdentity += "-" + strings.TrimSpace(string(data))
	description.Features = append(description.Features, provider.AddressBaseFeature, provider.DatabaseContextFeature)
	description.Engines[0].Features = append(description.Engines[0].Features, provider.DatabaseContextFeature)
	owner := &addressed{Provider: &backend.Provider{}}
	err = runtime.Serve(runtime.Server{Description: description, Sessions: owner, Inspector: owner, Renderer: owner, Executor: owner,
		SQLAnalyzer: owner, ValueNormalizer: owner, SourceDecoder: owner, ValueConverter: owner, DatabaseContexts: owner})
	if err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
}

// addressed opens the database file a relative address names under the
// address base directory, and reports that file as the database context.
type addressed struct{ *backend.Provider }

func (p *addressed) ResolveDatabaseContext(ctx context.Context, request *protocol.DatabaseContextRequest) (*protocol.DatabaseContext, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	path, err := databaseFile(request.GetAddressBaseDirectory(), request.GetAddress())
	if err != nil {
		return nil, err
	}
	return &protocol.DatabaseContext{Database: path, SourceDatabase: path}, nil
}

func (p *addressed) Open(ctx context.Context, request *protocol.OpenRequest) (*protocol.Session, error) {
	path, err := databaseFile(request.GetAddressBaseDirectory(), request.GetAddress())
	if err != nil {
		return nil, err
	}
	absolute, ok := proto.Clone(request).(*protocol.OpenRequest)
	if !ok {
		return nil, fmt.Errorf("clone the open request")
	}
	absolute.Address = (&url.URL{Scheme: "fixture", Path: "/" + strings.TrimPrefix(filepath.ToSlash(path), "/")}).String()
	session, err := p.Provider.Open(ctx, absolute)
	if err != nil {
		return nil, err
	}
	session.Context = &protocol.DatabaseContext{Database: path, SourceDatabase: path}
	return session, nil
}

// databaseFile resolves fixture://./<file> against base. Without a base, the
// file resolves against the working directory, as for every provider that does
// not list provider.AddressBaseFeature. The path is joined, never cleaned, so
// the operating system resolves it as it would for the host.
func databaseFile(base, address string) (string, error) {
	u, err := url.Parse(address)
	if err != nil || u.Scheme != "fixture" || u.Host != "." || u.Path == "" || u.RawQuery != "" {
		return "", fmt.Errorf("the working-directory fixture opens fixture://./<file>")
	}
	if base == "" {
		if base, err = os.Getwd(); err != nil {
			return "", err
		}
	}
	return provider.AddressPath(base, filepath.FromSlash(strings.TrimPrefix(u.Path, "/"))), nil
}
