package agentworkspace

import (
	"errors"
	"fmt"
	"io/fs"
	"path"
	"slices"
	"strings"
	"unicode"

	"ptah.run/internal/migratesum"
	"ptah.run/internal/pathguard"
)

// reservedWindowsNames are the device names Win32 resolves before it ever
// reaches the filesystem, with or without an extension.
//
// They are refused on every platform, not only on Windows, for the reason
// AGENTS.md states about the `atlas.hcl` confinement rule: a rule about what a
// file is allowed to be called must not depend on the machine reading the file.
// A migration named `CON.sql` written on Linux is a repository that cannot be
// checked out on Windows, and the agent that wrote it will not be there when
// that is discovered.
var reservedWindowsNames = []string{
	"CON", "PRN", "AUX", "NUL",
	"COM1", "COM2", "COM3", "COM4", "COM5", "COM6", "COM7", "COM8", "COM9",
	"LPT1", "LPT2", "LPT3", "LPT4", "LPT5", "LPT6", "LPT7", "LPT8", "LPT9",
}

// reservedDirectories are the directories no artifact class writes: Git runs
// the commands its configuration names, and .ptah holds the agent policy, the
// approval keys and the audit record.
var reservedDirectories = []string{".git", ".ptah"}

// integrityFileNames are the names of a migration directory's integrity file.
var integrityFileNames = []string{migratesum.FileName, migratesum.AtlasFileName}

// ignorableRunes are the code points HFS+ drops from a name before it looks it
// up, so a name holding one opens the file without it.
var ignorableRunes = &unicode.RangeTable{R16: []unicode.Range16{
	{Lo: 0x200c, Hi: 0x200f, Stride: 1},
	{Lo: 0x202a, Hi: 0x202e, Stride: 1},
	{Lo: 0x206a, Hi: 0x206f, Stride: 1},
	{Lo: 0xfeff, Hi: 0xfeff, Stride: 1},
}}

// openedName is the name a file system may open for segment: without the code
// points HFS+ ignores, without an NTFS stream suffix and trailing dots and
// spaces, in lower case.
func openedName(segment string) string {
	name := strings.Map(func(char rune) rune {
		if unicode.Is(ignorableRunes, char) {
			return -1
		}
		return char
	}, segment)
	name, _, _ = strings.Cut(name, ":")
	return FoldKey(strings.TrimRight(name, ". "))
}

// reservedDirectory reports the reserved directory segment names, including
// the short name NTFS gives it, such as GIT~1.
func reservedDirectory(segment string) (string, bool) {
	name := openedName(segment)
	for _, reserved := range reservedDirectories {
		short, number, isShort := strings.Cut(name, "~")
		if name == reserved || isShort && short == strings.TrimPrefix(reserved, ".") && isDigits(number) {
			return reserved, true
		}
	}
	return "", false
}

func isDigits(text string) bool {
	return text != "" && strings.Trim(text, "0123456789") == ""
}

// IntegrityFileName reports the migration integrity file segment names, however
// a file system would spell it.
func IntegrityFileName(segment string) (string, bool) {
	name := openedName(segment)
	if slices.Contains(integrityFileNames, name) {
		return name, true
	}
	return "", false
}

// IntegrityFileNames lists the names of a migration directory's integrity file.
func IntegrityFileNames() []string {
	return slices.Clone(integrityFileNames)
}

// maxSegmentBytes is the longest single path component. 255 is the limit almost
// every filesystem shares; a longer name fails at write time on most machines
// and at checkout time on the rest.
const maxSegmentBytes = 255

// validateRelativePath refuses every spelling that means something other than
// it looks like, and returns the cleaned path for the ones that do not.
//
// The list is not defensive programming. Each rule below refuses a spelling
// that reached a real caller somewhere: an absolute path pasted from an error
// message, a `..` composed by string concatenation, a Windows path handed to a
// slash-separated API, a drive letter that turns out to be a directory name on
// Linux, a trailing space that Win32 silently strips so two names become one.
//
// The kernel-level containment is [pathguard.OpenedDirectory]'s and stands on
// its own. This exists because a refusal naming the rule is a better answer than
// a rooted open failing with a system error, and because two of these -- the
// device names and the trailing separators -- are legal to the kernel and still
// wrong.
func validateRelativePath(raw string) (string, error) {
	if raw == "" {
		return "", fmt.Errorf("path is empty: %w", ErrUnsafePath)
	}
	if err := refuseUnsafeSpelling(raw); err != nil {
		return "", err
	}
	for segment := range strings.SplitSeq(raw, "/") {
		if err := validateSegment(raw, segment); err != nil {
			return "", err
		}
	}
	clean := path.Clean(raw)
	if clean != raw {
		// Clean is used as a comparison rather than as a repair. A caller whose
		// path needed cleaning wrote something other than what it meant, and
		// accepting the cleaned form would be Ptah deciding which of the two
		// readings was intended.
		return "", fmt.Errorf("path %q is not in its plain form (%q): %w", raw, clean, ErrUnsafePath)
	}
	return clean, nil
}

// refuseUnsafeSpelling catches the whole-string properties.
func refuseUnsafeSpelling(raw string) error {
	if pathguard.StartsAtRoot(raw) {
		switch {
		case strings.HasPrefix(raw, "/"):
			return fmt.Errorf("path %q is absolute: %w", raw, ErrUnsafePath)
		case strings.HasPrefix(raw, `\`):
			return fmt.Errorf("path %q contains a backslash: %w", raw, ErrUnsafePath)
		default:
			return fmt.Errorf("path %q names a drive: %w", raw, ErrUnsafePath)
		}
	}
	if strings.ContainsRune(raw, '\\') {
		return fmt.Errorf("path %q contains a backslash: %w", raw, ErrUnsafePath)
	}
	for _, char := range raw {
		if char < 0x20 || char == 0x7f {
			return fmt.Errorf("path %q contains a control character: %w", raw, ErrUnsafePath)
		}
	}
	return nil
}

// validateSegment catches the per-component properties.
func validateSegment(raw, segment string) error {
	switch segment {
	case "":
		return fmt.Errorf("path %q has an empty component: %w", raw, ErrUnsafePath)
	case ".":
		return fmt.Errorf("path %q has a %q component: %w", raw, ".", ErrUnsafePath)
	case "..":
		return fmt.Errorf("path %q leaves the artifact scope: %w", raw, ErrUnsafePath)
	}
	if len(segment) > maxSegmentBytes {
		return fmt.Errorf("path %q has a component longer than %d bytes: %w",
			raw, maxSegmentBytes, ErrUnsafePath)
	}
	if strings.HasSuffix(segment, " ") || strings.HasSuffix(segment, ".") {
		return fmt.Errorf("path %q has a component ending in a space or a dot: %w", raw, ErrUnsafePath)
	}
	if isReservedDeviceName(segment) {
		return fmt.Errorf("path %q names a reserved device: %w", raw, ErrUnsafePath)
	}
	return nil
}

// isReservedDeviceName reports a Win32 device name, extension or not. Win32
// drops the spaces in front of an extension, so `CON .sql` names the device too.
func isReservedDeviceName(segment string) bool {
	stem, _, _ := strings.Cut(segment, ".")
	return slices.Contains(reservedWindowsNames, strings.ToUpper(strings.TrimRight(stem, " ")))
}

// windowsReservedCharacters are the characters Windows allows in no file name.
// A backslash and the control characters are in no path this package accepts, so
// they are not here. On NTFS a colon does not fail: it separates the name of a
// file from the name of a stream inside it.
const windowsReservedCharacters = `<>:"|?*`

// refuseUnportableName refuses a new file whose name Windows does not allow, on
// every platform, for the reason [reservedWindowsNames] gives.
//
// A file the directory already holds stays writable: the damage is done, and a
// patch that deletes such a file or moves its content is the way out of it. The
// directory is listed rather than asked for the name, because Windows answers
// for `a:b` when the file `a` has a stream `b`.
func (s *Scope) refuseUnportableName(clean string) error {
	at := strings.IndexAny(clean, windowsReservedCharacters)
	if at < 0 {
		return nil
	}
	directory := path.Dir(clean)
	entries, err := fs.ReadDir(s.dir.FS(), directory)
	// Windows answers for a directory with such a name with an error of its own
	// rather than with "does not exist". It can hold no file there.
	unlisted := errors.Is(err, fs.ErrNotExist) || strings.ContainsAny(directory, windowsReservedCharacters)
	if err != nil && !unlisted {
		return err
	}
	if slices.ContainsFunc(entries, func(entry fs.DirEntry) bool { return entry.Name() == path.Base(clean) }) {
		return nil
	}
	return fmt.Errorf("path %q contains %q, which Windows does not allow in a file name: %w",
		clean, clean[at], ErrUnsafePath)
}

// FoldKey is the name two paths share when a case-insensitive filesystem cannot
// tell them apart.
//
// It exists because pathguard folds nothing -- its containment check is a byte
// comparison -- and because the failure that gap produces is quiet: on APFS or
// NTFS a patch naming `Users.sql` and `users.sql` is two changes and one file,
// so the second publication finds a destination that does not match what it
// expected and the patch half-applies. Detecting the collision while planning
// turns that into a refusal naming both paths.
//
// Simple Unicode case folding, which is what those filesystems approximate. It
// is not exact -- NTFS folds by a stored table and APFS by a normalization form
// -- and it does not have to be: the check refuses a collision, so being
// stricter than the filesystem costs a rejected patch and being looser would
// cost a half-applied one.
func FoldKey(relative string) string {
	return strings.ToLower(relative)
}
