package ociartifact

import (
	"context"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"strings"

	ocispec "github.com/opencontainers/image-spec/specs-go/v1"
	"oras.land/oras-go/v2/content/oci"
)

// LayoutScheme addresses an OCI image layout on disk rather than a registry.
//
// It is what an air-gapped environment has instead of a network: an artifact is
// copied into a directory on one side of the gap, carried across, and copied
// out on the other. The same directory serves as a release bundle, a registry
// backup, and a deterministic fixture for a test that must not depend on a
// server being up.
const LayoutScheme = "oci-layout://"

// IsLayoutRef reports whether a reference addresses a local image layout.
func IsLayoutRef(raw string) bool {
	return strings.HasPrefix(strings.TrimSpace(raw), LayoutScheme)
}

// LayoutPath returns the directory a layout reference names, and the tag it
// selects within that layout.
//
// The tag is optional and is separated by a colon, the way a registry reference
// separates one. A Windows drive letter is not a tag, so only a colon after the
// last path separator is read as one.
func LayoutPath(raw string) (path, tag string, err error) {
	trimmed := strings.TrimSpace(raw)
	if !IsLayoutRef(trimmed) {
		return "", "", fmt.Errorf("%q is not an %s reference", raw, LayoutScheme)
	}
	rest := strings.TrimPrefix(trimmed, LayoutScheme)
	if rest == "" {
		return "", "", fmt.Errorf("%s reference names no directory", LayoutScheme)
	}
	// Base ignores trailing separators. Remove them before using its
	// length as an offset into the original path, keeping volume roots.
	rootLen := len(filepath.VolumeName(rest)) + 1
	for len(rest) > rootLen && os.IsPathSeparator(rest[len(rest)-1]) {
		rest = rest[:len(rest)-1]
	}
	base := filepath.Base(rest)
	if _, suffix, found := strings.Cut(base, "@"); found && strings.Contains(suffix, ":") {
		return "", "", fmt.Errorf("an OCI image layout selects by tag, not by digest")
	}
	if index := strings.LastIndex(base, ":"); index > 0 {
		tag = base[index+1:]
		rest = rest[:len(rest)-len(base)+index]
	}
	if tag == "" {
		tag = DefaultTag
	}
	return rest, tag, nil
}

// OpenLayout opens the image layout a reference names for writing, and creates
// it when it is missing.
//
// Creating it is deliberate: the export half of an air-gap workflow is the
// first thing anyone runs, and refusing to create the directory would make the
// operator do by hand what the command is about to do anyway. A reader has no
// such reason and uses [OpenLayoutForRead].
func OpenLayout(raw string) (*oci.Store, string, error) {
	path, tag, err := LayoutPath(raw)
	if err != nil {
		return nil, "", err
	}
	store, err := oci.New(path)
	if err != nil {
		return nil, "", fmt.Errorf("open the OCI image layout %s: %w", path, err)
	}
	return store, tag, nil
}

// errLayoutReadOnly reports a write to a layout opened for reading.
var errLayoutReadOnly = errors.New("the OCI image layout is open for reading only")

// ReadOnlyLayout is an image layout opened for reading. It satisfies
// oras.Target, the type an endpoint has in both directions, and refuses the
// writes of that interface.
type ReadOnlyLayout struct{ *oci.ReadOnlyStore }

// Push refuses the write.
func (ReadOnlyLayout) Push(context.Context, ocispec.Descriptor, io.Reader) error {
	return errLayoutReadOnly
}

// Tag refuses the write.
func (ReadOnlyLayout) Tag(context.Context, ocispec.Descriptor, string) error {
	return errLayoutReadOnly
}

// OpenLayoutForRead opens the existing image layout a reference names, and
// writes nothing.
//
// A directory that is missing, or that is not an image layout, is an error that
// names it. Created there, an empty layout would answer "not found" for the
// tag, which hides a mistyped path or a transfer medium that is not mounted.
func OpenLayoutForRead(ctx context.Context, raw string) (ReadOnlyLayout, string, error) {
	path, tag, err := LayoutPath(raw)
	if err != nil {
		return ReadOnlyLayout{}, "", err
	}
	if _, err := os.Stat(path); err != nil {
		return ReadOnlyLayout{}, "", fmt.Errorf("open the OCI image layout: %w", err)
	}
	store, err := oci.NewFromFS(ctx, os.DirFS(path))
	if err != nil {
		return ReadOnlyLayout{}, "", fmt.Errorf("open the OCI image layout %s: %w", path, err)
	}
	return ReadOnlyLayout{ReadOnlyStore: store}, tag, nil
}
