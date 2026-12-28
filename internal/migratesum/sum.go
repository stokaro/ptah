// Package migratesum provides a migration-directory integrity check: a
// committed checksum file records the hash of every migration file plus a
// directory-level hash, so an out-of-band edit to an already-applied migration
// is caught in CI instead of silently breaking reproducibility (issue #161).
//
// # File format
//
// The sum file is line-oriented. The first line is the directory hash; each
// following line is a migration file and its hash:
//
//	h1:<base64 sha256 over the entries below>
//	0000000001_init.up.sql h1:<base64 sha256 of file contents>
//	0000000001_init.down.sql h1:<base64 sha256 of file contents>
//
// Ptah-format integrity uses ptah.sum and hashes each file independently.
// Atlas-format integrity uses atlas.sum-compatible chained hashes, matching
// Atlas's migration directory integrity file byte for byte.
package migratesum

import (
	"crypto/sha256"
	"encoding/base64"
	"errors"
	"fmt"
	"io/fs"
	"sort"
	"strings"

	"ptah.run/internal/atlashash"
	"ptah.run/internal/projectedvolume"
	"ptah.run/migration/migrationfile"
)

// FileName is the conventional integrity file inside a migrations directory.
const FileName = "ptah.sum"

// AtlasFileName is the conventional Atlas integrity file inside a migrations
// directory.
const AtlasFileName = "atlas.sum"

// hashPrefix marks a base64-encoded SHA-256 hash, matching Atlas's h1 scheme.
const hashPrefix = "h1:"

// Entry is one migration file and its content hash.
type Entry struct {
	// Name is the slash-separated path of the file relative to the
	// migrations directory.
	Name string
	// Hash is the h1: content hash of the file.
	Hash string
}

// SumFile is the parsed integrity file: a directory hash over all entries and
// the per-file entries themselves (sorted by name).
type SumFile struct {
	DirHash string
	Entries []Entry
}

// Compute walks fsys and builds the sum over every migration file the
// migrator recognizes (NNNNNNNNNN_description.(up|down).sql, including the
// .checkpoint. variant, and repeatable R__<identity>.sql files), so the
// checksum covers exactly what `ptah migrations up` and `ptah migrations down`
// execute. A file of a native migration format, such as
// NNNNNNNNNN_description.up.docfix.json, is covered byte for byte whichever
// engine declares the format, so hashing a directory needs no engine; running
// it needs one that declares the format. The ptah.sum file itself and any
// non-migration file are excluded.
func Compute(fsys fs.FS) (*SumFile, error) {
	return ComputeWithFormat(fsys, migrationfile.DirFormatAuto)
}

// ComputeWithFormat walks fsys and builds the sum over every migration file
// recognized by the selected directory format, native formats included as
// [Compute] includes them. A directory atlas.sum governs is hashed as Atlas
// hashes it, over its top-level .sql files.
func ComputeWithFormat(fsys fs.FS, format migrationfile.DirFormat) (*SumFile, error) {
	normalized, err := migrationfile.ParseDirFormat(string(format))
	if err != nil {
		return nil, err
	}

	fsys, err = projectedvolume.Visible(fsys)
	if err != nil {
		return nil, fmt.Errorf("read migration directory: %w", err)
	}
	useAtlasHash, err := AtlasGoverns(fsys, normalized)
	if err != nil {
		return nil, err
	}
	if useAtlasHash {
		// atlas.sum hashes the .sql files alone, so a native file it would
		// leave out refuses the directory, as a run of it does.
		if err := migrationfile.RefuseAtlasNativeFiles(fsys); err != nil {
			return nil, err
		}
		return computeAtlas(fsys)
	}

	reading := migrationfile.Reading{Format: normalized, AnyMigrationFormat: true}
	files, err := reading.Discover(fsys)
	if err != nil {
		return nil, err
	}
	// A repeatable migration runs from the directory as a versioned one does,
	// so the sum covers it too: an edit that has not been hashed is refused
	// before it runs. The entry hashes the file's bytes, which is also the
	// digest the migrator records for it.
	repeatables, err := reading.DiscoverRepeatables(fsys)
	if err != nil {
		return nil, err
	}
	paths := make([]string, 0, len(files)+len(repeatables))
	for _, file := range files {
		paths = append(paths, file.Path)
	}
	for _, repeatable := range repeatables {
		paths = append(paths, repeatable.Path)
	}

	entries := make([]Entry, 0, len(paths))
	for _, name := range paths {
		data, err := fs.ReadFile(fsys, name)
		if err != nil {
			return nil, fmt.Errorf("failed to read %s: %w", name, err)
		}
		entries = append(entries, Entry{Name: name, Hash: hashContent(data)})
	}
	sort.Slice(entries, func(i, j int) bool { return entries[i].Name < entries[j].Name })

	return &SumFile{DirHash: dirHash(entries), Entries: entries}, nil
}

// FileNameForFormat returns the integrity file written by the selected
// explicit format. Auto mode preserves Ptah's default ptah.sum output.
func FileNameForFormat(format migrationfile.DirFormat) (string, error) {
	normalized, err := migrationfile.ParseDirFormat(string(format))
	if err != nil {
		return "", err
	}
	if normalized == migrationfile.DirFormatAtlas {
		return AtlasFileName, nil
	}
	return FileName, nil
}

// Bytes renders the sum file in its on-disk form.
func (s *SumFile) Bytes() []byte {
	var b strings.Builder
	b.WriteString(s.DirHash)
	b.WriteByte('\n')
	for _, e := range s.Entries {
		b.WriteString(e.Name)
		b.WriteByte(' ')
		b.WriteString(e.Hash)
		b.WriteByte('\n')
	}
	return []byte(b.String())
}

// Parse reads a sum file. It tolerates a trailing newline and CRLF line
// endings (a checkout on Windows, or git autocrlf, must not report false
// drift) but rejects structurally malformed content so a corrupt sum file is
// an explicit error rather than a silent mismatch.
func Parse(data []byte) (*SumFile, error) {
	lines := strings.Split(strings.TrimRight(string(data), "\r\n"), "\n")
	dirLine := strings.TrimRight(lines[0], "\r")
	if dirLine == "" {
		return nil, fmt.Errorf("empty or missing directory hash line")
	}
	if !validHash(dirLine) {
		return nil, fmt.Errorf("malformed directory hash line: %q", dirLine)
	}
	sum := &SumFile{DirHash: dirLine}
	seen := make(map[string]struct{}, len(lines)-1)
	for _, line := range lines[1:] {
		line = strings.TrimRight(line, "\r")
		if line == "" {
			continue
		}
		// Split on the LAST space: a migration description may legally
		// contain spaces (the migrator's name regex allows any character),
		// but an h1: base64 hash never does, so the trailing token is the
		// hash and everything before it is the file name.
		idx := strings.LastIndex(line, " ")
		if idx <= 0 {
			return nil, fmt.Errorf("malformed entry line: %q", line)
		}
		name, hash := line[:idx], line[idx+1:]
		if !validHash(hash) {
			return nil, fmt.Errorf("malformed entry line: %q", line)
		}
		if _, ok := seen[name]; ok {
			return nil, fmt.Errorf("duplicate entry for %q", name)
		}
		seen[name] = struct{}{}
		sum.Entries = append(sum.Entries, Entry{Name: name, Hash: hash})
	}
	return sum, nil
}

// validHash reports whether s is a well-formed h1: hash: the prefix plus a
// standard-base64 SHA-256 digest. Rejecting a syntactically broken hash at
// parse time keeps a corrupt ptah.sum a usage error (exit 2) rather than
// masquerading as content drift (exit 1).
func validHash(s string) bool {
	rest, ok := strings.CutPrefix(s, hashPrefix)
	if !ok {
		return false
	}
	decoded, err := base64.StdEncoding.DecodeString(rest)
	return err == nil && len(decoded) == sha256.Size
}

// hashContent returns the h1: content hash of a migration file.
func hashContent(data []byte) string {
	sum := sha256.Sum256(data)
	return hashPrefix + base64.StdEncoding.EncodeToString(sum[:])
}

// dirHash returns the h1: hash over the (sorted) entries, binding every file
// name and content hash into a single directory-level checksum.
func dirHash(entries []Entry) string {
	h := sha256.New()
	for _, e := range entries {
		fmt.Fprintf(h, "%s %s\n", e.Name, e.Hash)
	}
	return hashPrefix + base64.StdEncoding.EncodeToString(h.Sum(nil))
}

// AtlasGoverns reports whether atlas.sum is the integrity file of a directory
// read in format: the Atlas format always, the Ptah format never, and the
// automatic one when the directory holds atlas.sum at its root. The Atlas
// hasher covers top-level *.sql files only, so it is also the condition on
// which [migrationfile.Discover] narrows what runs to the files atlas.sum
// covers.
func AtlasGoverns(fsys fs.FS, format migrationfile.DirFormat) (bool, error) {
	format, err := migrationfile.ParseDirFormat(string(format))
	if err != nil {
		return false, err
	}
	switch format {
	case migrationfile.DirFormatAtlas:
		return true, nil
	case migrationfile.DirFormatPtah:
		return false, nil
	}
	return hasFile(fsys, AtlasFileName)
}

func hasFile(fsys fs.FS, name string) (bool, error) {
	_, err := fs.Stat(fsys, name)
	if err == nil {
		return true, nil
	}
	if errors.Is(err, fs.ErrNotExist) {
		return false, nil
	}
	return false, err
}

func computeAtlas(fsys fs.FS) (*SumFile, error) {
	names, err := fs.Glob(fsys, "*.sql")
	if err != nil {
		return nil, err
	}
	sort.Strings(names)
	return ComputeAtlasFiles(fsys, names)
}

// ComputeAtlasFiles builds the Atlas-format sum over exactly names, hashed in
// the order given.
//
// Atlas chains each file's name and contents into one running hash, so the
// caller decides both the membership and the order of the result. A migration
// directory written by another tool and read through Atlas's ?format= covers a
// different set of source files, and Flyway orders them other than by name, so
// the file set is resolved by the caller (see
// atlasmigrateimport.SumFileNames) rather than rediscovered here.
//
// A file carrying an "atlas:sum ignore" directive contributes its name to the
// running hash but neither its contents nor an entry, matching Atlas.
//
// A covered name that cannot be read fails the whole computation rather than
// being skipped, so no sum is produced over a subset of what the caller
// selected. A covered name that turns out to be a DIRECTORY is reported as
// [ErrCoveredEntryUnreadable]; see readCoveredEntry.
func ComputeAtlasFiles(fsys fs.FS, names []string) (*SumFile, error) {
	if err := checkDuplicateNames(names); err != nil {
		return nil, err
	}

	entries := make([]Entry, 0, len(names))
	chain := atlashash.NewChain()
	for _, name := range names {
		data, err := readCoveredEntry(fsys, name)
		if err != nil {
			return nil, err
		}
		ignored := atlashash.IsSumIgnored(data)
		if ignored {
			chain.AddName(name)
			continue
		}
		hash := chain.Add(name, data)
		entries = append(entries, Entry{Name: name, Hash: hash})
	}

	return &SumFile{DirHash: atlasDirHash(entries), Entries: entries}, nil
}

// checkDuplicateNames rejects a repeated file name. Parse refuses a sum file
// holding duplicate entries, so computing one would produce a sum that can
// never verify against itself — a silent, permanent failure worth catching
// where it originates.
func checkDuplicateNames(names []string) error {
	seen := make(map[string]struct{}, len(names))
	for _, name := range names {
		if _, ok := seen[name]; ok {
			return fmt.Errorf("duplicate migration file name %q", name)
		}
		seen[name] = struct{}{}
	}
	return nil
}

func atlasDirHash(entries []Entry) string {
	h := sha256.New()
	for _, entry := range entries {
		_, _ = h.Write([]byte(entry.Name))
		_, _ = h.Write([]byte(strings.TrimPrefix(entry.Hash, hashPrefix)))
	}
	return hashPrefix + base64.StdEncoding.EncodeToString(h.Sum(nil))
}

// HashFormat selects the integrity file for migrations hash. An existing sum
// takes precedence. Without one, use the same discovery as the native reader.
func HashFormat(fsys fs.FS, format migrationfile.DirFormat) (migrationfile.DirFormat, error) {
	if format != migrationfile.DirFormatAuto {
		return format, nil
	}
	name, err := fileNameForVerify(fsys, format)
	if err != nil {
		return "", err
	}
	if name == AtlasFileName {
		return migrationfile.DirFormatAtlas, nil
	}
	present, err := hasFile(fsys, FileName)
	if err != nil {
		return "", err
	}
	if present {
		return migrationfile.DirFormatPtah, nil
	}
	reading := migrationfile.Reading{Format: format, AnyMigrationFormat: true}
	files, err := reading.Discover(fsys)
	if err != nil {
		return "", err
	}
	if len(files) > 0 && files[0].Format == migrationfile.DirFormatAtlas {
		for _, file := range files {
			if strings.Contains(file.Path, "/") {
				return "", fmt.Errorf("cannot write atlas.sum because it would omit nested migration %s", file.Path)
			}
		}
		return migrationfile.DirFormatAtlas, nil
	}
	return migrationfile.DirFormatPtah, nil
}
