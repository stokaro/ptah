package devdocker

import (
	"context"
	"crypto/sha256"
	"errors"
	"fmt"
	"strings"
	"sync"
)

// ExistingSetup checks a directly connected scratch database, applies its
// baseline, and returns a release function that restores the empty state.
type ExistingSetup func(context.Context, string, string) (func(), error)

type existingDeclaration struct {
	baseline string
	setup    ExistingSetup
}

var existingDeclarations sync.Map
var existingClaims sync.Map

const referenceSeparator = "#ptah.dev."

// DeclareExisting binds the baseline to the exact URL without placing the
// SQL in a connection string or performing work during project evaluation.
func DeclareExisting(raw, baseline string, prepare ExistingSetup) string {
	digest := sha256.Sum256([]byte(raw + "\x00" + baseline))
	key := fmt.Sprintf("%x", digest)
	existingDeclarations.Store(key, existingDeclaration{baseline: baseline, setup: prepare})
	return raw + referenceSeparator + key
}

func existingReference(raw string) bool { return strings.Contains(raw, referenceSeparator) }

func resolveExisting(ctx context.Context, reference string) (string, func(), error) {
	raw, key, _ := strings.Cut(reference, referenceSeparator)
	stored, ok := existingDeclarations.Load(key)
	if !ok {
		return "", func() {}, errors.New("unresolved dev database declaration")
	}
	setup, ok := stored.(existingDeclaration)
	if !ok {
		return "", func() {}, errors.New("invalid prepared dev database declaration")
	}
	if fmt.Sprintf("%x", sha256.Sum256([]byte(raw+"\x00"+setup.baseline))) != key {
		return "", func() {}, errors.New("dev database URL changed after baseline declaration")
	}
	if _, busy := existingClaims.LoadOrStore(raw, struct{}{}); busy {
		return "", func() {}, errors.New("prepared dev database is already in use")
	}
	restore, err := setup.setup(ctx, raw, setup.baseline)
	if err != nil {
		existingClaims.Delete(raw)
		return "", func() {}, err
	}
	recordStartingPoint(raw)
	return raw, sync.OnceFunc(func() {
		forgetStartingPoint(raw)
		restore()
		existingClaims.Delete(raw)
	}), nil
}
