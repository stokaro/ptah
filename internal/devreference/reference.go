// Package devreference binds project baselines to existing scratch databases.
package devreference

import (
	"crypto/sha256"
	"errors"
	"fmt"
	"strings"
	"sync"
)

var existingDeclarations sync.Map

const referenceSeparator = "#ptah.dev."

// Declare binds the baseline to the exact URL without putting SQL
// in the connection string. A reference survives resolution until the caller
// checks aliases and locks the connected database.
func Declare(raw, baseline string) string {
	key := existingKey(raw, baseline)
	existingDeclarations.Store(key, baseline)
	return raw + referenceSeparator + key
}

func existingKey(raw, baseline string) string {
	return fmt.Sprintf("%x", sha256.Sum256([]byte(raw+"\x00"+baseline)))
}

// IsReference reports whether a dev URL carries a project baseline.
func IsReference(raw string) bool { return strings.Contains(raw, referenceSeparator) }

// Lookup returns the unscoped declaration without running any SQL.
func Lookup(reference string) (raw, baseline string, err error) {
	raw, key, ok := strings.Cut(reference, referenceSeparator)
	if !ok {
		return "", "", errors.New("missing dev database declaration")
	}
	stored, ok := existingDeclarations.Load(key)
	if !ok {
		return "", "", errors.New("unresolved dev database declaration")
	}
	baseline, ok = stored.(string)
	if !ok || existingKey(raw, baseline) != key {
		return "", "", errors.New("dev database URL changed after baseline declaration")
	}
	return raw, baseline, nil
}

// Address removes a registered reference before parsing the address with
// the database driver. PostgreSQL treats the fragment as part of the last
// option. The connection keeps the original URL for the realm lock.
func Address(raw string) string {
	address, key, ok := strings.Cut(raw, referenceSeparator)
	if ok {
		if _, registered := existingDeclarations.Load(key); registered {
			return address
		}
	}
	return raw
}
