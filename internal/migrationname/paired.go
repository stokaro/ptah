// Package migrationname normalizes descriptions for native migration files.
package migrationname

import (
	"fmt"
	"regexp"
	"strings"
)

var unsupportedPairedCharacters = regexp.MustCompile(`[^a-z0-9_-]+`)

// PairedDescription returns the description between a paired file's version
// and direction. Hyphens and underscores survive, spaces become underscores,
// and the remaining characters are lowercased and limited to ASCII letters
// and digits.
func PairedDescription(description string) string {
	description = strings.ReplaceAll(strings.ToLower(description), " ", "_")
	return unsupportedPairedCharacters.ReplaceAllString(description, "")
}

// ValidatePairedDescription rejects names that cannot produce a readable
// paired file. Callers that supply a default resolve it before validation.
func ValidatePairedDescription(description string) error {
	if description == "" {
		return fmt.Errorf("migration name is required")
	}
	if PairedDescription(description) == "" {
		return fmt.Errorf("migration name must contain letters, digits, underscores, or hyphens")
	}
	return nil
}
