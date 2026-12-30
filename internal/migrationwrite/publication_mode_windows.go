//go:build windows

package migrationwrite

import "ptah.run/internal/pathguard"

func platformPublicationMode(*pathguard.OpenedDirectory, string) (publicationMode, error) {
	return publicationModeWriteThroughMove, nil
}
