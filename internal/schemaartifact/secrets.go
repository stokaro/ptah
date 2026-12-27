package schemaartifact

import (
	"errors"
	"fmt"
	"io/fs"

	"ptah.run/internal/chschemasecret"
	"ptah.run/internal/chsecret"
)

// errSecret is the reason a schema whose text holds a credential is refused:
// everyone who can pull the artifact could read it, and an artifact is addressed
// by its digest, so a moved tag does not take it back.
var errSecret = errors.New("schema artifact cannot contain a credential")

// refuseSecrets refuses a snapshot that carries a literal secret, as
// [chschemasecret.Find] finds one. The error names the block and never repeats
// the secret. dialect is the one the caller read the schema with, or "".
func refuseSecrets(snapshot fs.FS, checks []byte, dialect string) error {
	source, err := fs.ReadFile(snapshot, FileName)
	if err != nil {
		return fmt.Errorf("read canonical schema HCL: %w", err)
	}
	place, owner, err := chschemasecret.Find(source, checks, dialect)
	if err != nil {
		return err
	}
	if place == "" {
		return nil
	}
	refusal := fmt.Errorf("%w: %s in %s holds one; %s", errSecret, place, owner, chsecret.Hint)
	if dialect == "" {
		return fmt.Errorf("%w; if this schema is not for ClickHouse, name its engine with --dialect, or with --dev-url in ptah-compat", refusal)
	}
	return refusal
}
