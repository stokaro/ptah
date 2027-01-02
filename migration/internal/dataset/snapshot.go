package dataset

import (
	"archive/zip"
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"io"
	"io/fs"
	"strings"

	"ptah.run/internal/artifactstore"
)

const (
	snapshotManifest = "dataset.yaml"
	maxSnapshotBytes = 128 << 20
)

// PinSnapshot verifies a ZIP snapshot and records the digest of its archive,
// manifest, and each included CSV before test cases start.
func PinSnapshot(ctx context.Context, source string) (Pin, error) {
	dataset, err := openSnapshot(ctx, source)
	if err != nil {
		return Pin{}, err
	}
	pin := dataset.Pin()
	pin.archiveSource = source
	return pin, nil
}

// ReopenSource revalidates the file or snapshot represented by a pin.
func ReopenSource(ctx context.Context, pin Pin) (*Dataset, error) {
	if pin.definition != nil {
		opened, err := pin.definition.open()
		if err != nil {
			return nil, &unreadable{err: err}
		}
		return verifyPin(opened, pin)
	}
	if pin.archiveSource == "" {
		return Reopen(pin)
	}
	opened, err := openSnapshot(ctx, pin.archiveSource)
	if err != nil {
		return nil, &unreadable{err: err}
	}
	return verifyPin(opened, pin)
}

func openSnapshot(ctx context.Context, source string) (*Dataset, error) {
	data, display, err := readSnapshot(ctx, source)
	if err != nil {
		return nil, err
	}
	archive, err := zip.NewReader(bytes.NewReader(data), int64(len(data)))
	if err != nil {
		return nil, refusef("%s: read dataset ZIP: %v", display, err)
	}
	if err := validateSnapshotEntries(archive); err != nil {
		return nil, refusef("%s: %v", display, err)
	}
	manifest, err := archive.Open(snapshotManifest)
	if err != nil {
		return nil, refusef("%s: open %s: %v", display, snapshotManifest, err)
	}
	defer func() { _ = manifest.Close() }()
	snapshot, err := io.ReadAll(io.LimitReader(manifest, MaxManifestBytes+1))
	if err != nil {
		return nil, refusef("%s: read %s: %v", display, snapshotManifest, err)
	}
	if int64(len(snapshot)) > MaxManifestBytes {
		return nil, refusef("%s: %s exceeds %d bytes", display, snapshotManifest, MaxManifestBytes)
	}
	dataset, err := openManifest(display, snapshot, archive)
	if err != nil {
		return nil, err
	}
	digest := sha256.Sum256(data)
	dataset.archiveDigest = hex.EncodeToString(digest[:])
	return dataset, nil
}

func validateSnapshotEntries(archive *zip.Reader) error {
	seen := make(map[string]bool)
	for _, entry := range archive.File {
		name := strings.TrimSuffix(entry.Name, "/")
		if name == "." || !fs.ValidPath(name) || strings.ContainsAny(name, "\\:") || seen[name] {
			return fmt.Errorf("invalid or duplicate ZIP path %q", entry.Name)
		}
		if mode := entry.Mode(); !mode.IsRegular() && !mode.IsDir() {
			return fmt.Errorf("ZIP entry %q is not a regular file or directory", entry.Name)
		}
		seen[name] = true
	}
	return nil
}

func readSnapshot(ctx context.Context, source string) ([]byte, string, error) {
	if artifactstore.IsReference(source) {
		ref, err := artifactstore.ParseRoot(source)
		if err != nil {
			return nil, "", err
		}
		data, err := artifactstore.ReadObject(ctx, ref, maxSnapshotBytes)
		return data, ref.String(), err
	}
	if strings.Contains(source, "://") {
		return nil, "", refusef("the snapshot must be a local ZIP or an s3://, gs:// or azureblob:// object")
	}
	data, err := readBounded(source, maxSnapshotBytes, "the dataset snapshot")
	return data, source, err
}
