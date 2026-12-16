// Package main serves the fixture from a working directory of its own. It
// reads the configuration file its --config argument names, relative to its
// working directory, and resolves a relative fixture address such as
// fixture:app.db against the request's address base directory. A session
// names the file it opened as its database and the configuration it read as
// its server version, so a process test sees each directory do its own job.
package main

import (
	"context"
	"flag"
	"fmt"
	"net/url"
	"os"
	"path/filepath"
	"strings"

	"example.com/ptah-fixture-provider/backend"
	protocol "ptah.run/provider-sdk/protocol/experimental"
	"ptah.run/provider-sdk/provider"
	"ptah.run/provider-sdk/runtime"
)

func main() {
	config := flag.String("config", "", "the configuration file, relative to the working directory")
	flag.Parse()
	data, err := os.ReadFile(*config)
	if err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
	description := backend.Description()
	description.SemanticIdentity += "-sdk-address-base"
	description.Features = append(description.Features, provider.AddressBaseFeature, provider.DatabaseContextFeature)
	description.Engines[0].Features = append(description.Engines[0].Features, provider.DatabaseContextFeature)
	owner := &baseOwner{Provider: &backend.Provider{}, configuration: strings.TrimSpace(string(data))}
	if err := runtime.Serve(runtime.Server{Description: description, Sessions: owner, Inspector: owner, Renderer: owner, Executor: owner,
		SQLAnalyzer: owner, ValueNormalizer: owner, SourceDecoder: owner, ValueConverter: owner, DatabaseContexts: owner}); err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
}

type baseOwner struct {
	*backend.Provider
	configuration string
}

// file is the database file a relative fixture address names, resolved
// against base, or against the working directory when the host sent none. It
// is not cleaned, so a climb through a symbolic link in the base resolves as
// the operating system resolves it.
func file(base, address string) (string, error) {
	u, err := url.Parse(address)
	if err != nil || u.Scheme != "fixture" || u.Opaque == "" {
		return "", fmt.Errorf("the address names no relative fixture file")
	}
	if base == "" {
		if base, err = os.Getwd(); err != nil {
			return "", err
		}
	}
	return provider.AddressPath(base, filepath.FromSlash(u.Opaque)), nil
}

func (*baseOwner) ResolveDatabaseContext(_ context.Context, request *protocol.DatabaseContextRequest) (*protocol.DatabaseContext, error) {
	path, err := file(request.GetAddressBaseDirectory(), request.GetAddress())
	if err != nil {
		return nil, err
	}
	return &protocol.DatabaseContext{Database: path, SourceDatabase: path}, nil
}

func (o *baseOwner) Open(ctx context.Context, request *protocol.OpenRequest) (*protocol.Session, error) {
	path, err := file(request.GetAddressBaseDirectory(), request.GetAddress())
	if err != nil {
		return nil, err
	}
	absolute := &url.URL{Scheme: "fixture", Path: "/" + strings.TrimPrefix(filepath.ToSlash(path), "/")}
	session, err := o.Provider.Open(ctx, &protocol.OpenRequest{Engine: request.GetEngine(), Address: absolute.String()})
	if err != nil {
		return nil, err
	}
	session.Database, session.ServerVersion = path, o.configuration
	session.Context = &protocol.DatabaseContext{Database: path, SourceDatabase: path}
	return session, nil
}
