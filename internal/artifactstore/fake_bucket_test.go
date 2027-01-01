package artifactstore_test

import (
	"context"
	"fmt"
	"maps"
	"slices"
	"strings"
	"sync"

	"ptah.run/internal/artifactstore"
)

// fakeBucket is an in-memory [artifactstore.Bucket]. failWith, when set,
// answers every request, which is how a test stands in for a store that is
// down or refuses.
type fakeBucket struct {
	mu       sync.Mutex
	objects  map[string][]byte
	failWith error
	reads    int
}

func newFakeBucket() *fakeBucket {
	return &fakeBucket{objects: make(map[string][]byte)}
}

func (b *fakeBucket) fail(err error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	b.failWith = err
}

func (b *fakeBucket) keys() []string {
	b.mu.Lock()
	defer b.mu.Unlock()
	return slices.Sorted(maps.Keys(b.objects))
}

// readCount is the number of reads the bucket was asked, answered or not.
func (b *fakeBucket) readCount() int {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.reads
}

func (b *fakeBucket) set(key string, data []byte) {
	b.mu.Lock()
	defer b.mu.Unlock()
	b.objects[key] = data
}

func (b *fakeBucket) Get(_ context.Context, key string, maxBytes int64) ([]byte, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	b.reads++
	if b.failWith != nil {
		return nil, b.failWith
	}
	data, ok := b.objects[key]
	if !ok {
		return nil, fmt.Errorf("%s: %w", key, artifactstore.ErrObjectNotFound)
	}
	if int64(len(data)) > maxBytes {
		return nil, fmt.Errorf("%s: %w", key, artifactstore.ErrDigestMismatch)
	}
	return slices.Clone(data), nil
}

func (b *fakeBucket) Exists(_ context.Context, key string) (bool, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	b.reads++
	if b.failWith != nil {
		return false, b.failWith
	}
	_, ok := b.objects[key]
	return ok, nil
}

func (b *fakeBucket) Put(_ context.Context, key string, data []byte) error {
	b.mu.Lock()
	defer b.mu.Unlock()
	if b.failWith != nil {
		return b.failWith
	}
	b.objects[key] = slices.Clone(data)
	return nil
}

func (b *fakeBucket) PutIfAbsent(_ context.Context, key string, data []byte) error {
	b.mu.Lock()
	defer b.mu.Unlock()
	if b.failWith != nil {
		return b.failWith
	}
	if _, ok := b.objects[key]; ok {
		return fmt.Errorf("%s: %w", key, artifactstore.ErrObjectExists)
	}
	b.objects[key] = slices.Clone(data)
	return nil
}

func (b *fakeBucket) List(_ context.Context, prefix string, visit func(artifactstore.Object) error) error {
	b.mu.Lock()
	defer b.mu.Unlock()
	if b.failWith != nil {
		return b.failWith
	}
	for _, key := range slices.Sorted(maps.Keys(b.objects)) {
		if !strings.HasPrefix(key, prefix) {
			continue
		}
		if err := visit(artifactstore.Object{Key: key, Size: int64(len(b.objects[key]))}); err != nil {
			return err
		}
	}
	return nil
}
