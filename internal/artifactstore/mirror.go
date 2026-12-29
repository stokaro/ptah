package artifactstore

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"sync"
	"time"

	ocispec "github.com/opencontainers/image-spec/specs-go/v1"
	"oras.land/oras-go/v2"
	"oras.land/oras-go/v2/errdef"
)

// Store is one member of a [Mirror]: a target and the name a message gives
// it.
type Store struct {
	// Name is the reference the store was opened from, as an error names it.
	Name string
	// Target is the store itself.
	Target oras.Target
}

// onceTagger is the conditional tag write a store may offer. [Target] offers
// it; a registry does not, and its tag is checked and then written.
type onceTagger interface {
	TagOnce(ctx context.Context, desc ocispec.Descriptor, reference string) (ocispec.Descriptor, error)
}

// Mirror writes to a primary store and its backups, and reads from the first
// one available. See the package documentation for the rules.
//
// A Mirror remembers a store it found unavailable during a read and does not
// ask it again: an artifact is a manifest and several layers, and asking a
// stopped primary once per layer multiplies every client's retry delay by the
// layer count.
type Mirror struct {
	// AttemptTimeout reserves time for backups when the first store
	// stays silent. Zero leaves the limit to the caller.
	AttemptTimeout time.Duration
	stores         []Store

	mu      sync.Mutex
	skipped int
	served  int
	// passed holds why each store a read passed over was unavailable, in
	// store order.
	passed []error
}

// NewMirror composes primary with backups, in the order a read tries them.
func NewMirror(primary Store, backups ...Store) *Mirror {
	return &Mirror{stores: append([]Store{primary}, backups...)}
}

func (m *Mirror) firstReadable() int {
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.skipped
}

func (m *Mirror) markUnavailable(index int, cause error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if index >= m.skipped {
		m.passed = append(m.passed, cause)
	}
	m.skipped = max(m.skipped, index+1)
}

func (m *Mirror) markServed(index int) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.served = max(m.served, index)
}

// ServedBy names the store that answered the reads. When that store is a
// backup, cause is not nil: it joins the error of each store the reads passed
// over, the primary's first, each prefixed with the store's name, so a caller
// can say why the primary did not serve. When the primary answered, and before
// any read, cause is nil and name is the primary's.
//
// A store passes a read on only while it is unavailable and is not asked
// again, so every read after the first fallback came from the store named
// here.
func (m *Mirror) ServedBy() (name string, cause error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.served == 0 {
		return m.stores[0].Name, nil
	}
	return m.stores[m.served].Name, errors.Join(m.passed[:min(m.served, len(m.passed))]...)
}

// read runs op against each store in turn until one answers. Only an
// unavailable store passes the read on; every other answer, "not found"
// included, is the answer.
func (m *Mirror) read(ctx context.Context, op readAttempt) (io.ReadCloser, error) {
	var failures []error
	for index := m.firstReadable(); index < len(m.stores); index++ {
		store := m.stores[index]
		body, err := m.attempt(ctx, index, op)
		if err == nil {
			m.markServed(index)
			return body, nil
		}
		failure := fmt.Errorf("%s: %w", store.Name, err)
		failures = append(failures, failure)
		if ctx.Err() != nil || !IsUnavailable(err) {
			return nil, errors.Join(failures...)
		}
		m.markUnavailable(index, failure)
	}
	return nil, errors.Join(failures...)
}

type readAttempt func(context.Context, Store) (io.ReadCloser, error)

func (m *Mirror) attempt(ctx context.Context, index int, op readAttempt) (io.ReadCloser, error) {
	store := m.stores[index]
	if index == len(m.stores)-1 || m.AttemptTimeout <= 0 {
		return op(ctx, store)
	}
	first, cancel := context.WithCancelCause(ctx)
	timer := time.AfterFunc(m.AttemptTimeout, func() { cancel(context.DeadlineExceeded) })
	// Redirects, authentication challenges and retries are part of the wait.
	// Only a requested object can switch to the full transfer budget.
	body, err := op(context.WithValue(first, attemptTimerKey{}, timer), store)
	timer.Stop()
	if err != nil && ctx.Err() == nil && errors.Is(context.Cause(first), context.DeadlineExceeded) && !isRefusal(err) {
		err = fmt.Errorf("no response within %s: %w", m.AttemptTimeout, context.DeadlineExceeded)
	}
	if body == nil || err != nil {
		cancel(nil)
		return body, err
	}
	return &mirrorBody{ReadCloser: body, cancel: cancel}, nil
}

// attemptTimerKey lets a bucket that buffers a layer inside Fetch signal
// when it has received the response headers for that layer.
type attemptTimerKey struct{}

type mirrorBody struct {
	io.ReadCloser
	cancel context.CancelCauseFunc
}

func (b *mirrorBody) Close() error {
	defer b.cancel(nil)
	return b.ReadCloser.Close()
}

// Fetch reads a blob from the first available store.
func (m *Mirror) Fetch(ctx context.Context, desc ocispec.Descriptor) (io.ReadCloser, error) {
	return m.read(ctx, func(attempt context.Context, store Store) (io.ReadCloser, error) {
		return store.Target.Fetch(attempt, desc)
	})
}

// Resolve answers a tag or a digest from the first available store.
func (m *Mirror) Resolve(ctx context.Context, reference string) (ocispec.Descriptor, error) {
	var desc ocispec.Descriptor
	_, err := m.read(ctx, func(attempt context.Context, store Store) (io.ReadCloser, error) {
		resolved, err := store.Target.Resolve(attempt, reference)
		desc = resolved
		return nil, err
	})
	return desc, err
}

// Exists reports whether every store holds the blob. A blob one store lacks
// is one a push must still write, so a single holder is not enough.
func (m *Mirror) Exists(ctx context.Context, desc ocispec.Descriptor) (bool, error) {
	for _, store := range m.stores {
		exists, err := store.Target.Exists(ctx, desc)
		if err != nil {
			return false, fmt.Errorf("%s: %w", store.Name, err)
		}
		if !exists {
			return false, nil
		}
	}
	return true, nil
}

// Push writes the blob to every store, primary first. A store that already
// holds it is satisfied; any other failure fails the push.
func (m *Mirror) Push(ctx context.Context, expected ocispec.Descriptor, content io.Reader) error {
	data, err := io.ReadAll(io.LimitReader(content, expected.Size+1))
	if err != nil {
		return fmt.Errorf("read blob %s: %w", expected.Digest, err)
	}
	if err := verifyContent(data, expected); err != nil {
		return err
	}
	for _, store := range m.stores {
		err := store.Target.Push(ctx, expected, bytes.NewReader(data))
		if err != nil && !errors.Is(err, errdef.ErrAlreadyExists) {
			return fmt.Errorf("%s: %w", store.Name, err)
		}
	}
	return nil
}

// Tag points reference at desc in every store, primary first.
func (m *Mirror) Tag(ctx context.Context, desc ocispec.Descriptor, reference string) error {
	for _, store := range m.stores {
		if err := store.Target.Tag(ctx, desc, reference); err != nil {
			return fmt.Errorf("%s: %w", store.Name, err)
		}
	}
	return nil
}

// TagOnce creates reference in every store that lacks it and returns the
// first descriptor that differs from desc, or desc when every store agrees.
// A store with a conditional write uses it; any other store is resolved and
// then tagged.
func (m *Mirror) TagOnce(ctx context.Context, desc ocispec.Descriptor, reference string) (ocispec.Descriptor, error) {
	for _, store := range m.stores {
		held, err := tagOnce(ctx, store.Target, desc, reference)
		if err != nil {
			return ocispec.Descriptor{}, fmt.Errorf("%s: %w", store.Name, err)
		}
		if held.Digest != desc.Digest {
			return held, nil
		}
	}
	return desc, nil
}

func tagOnce(ctx context.Context, target oras.Target, desc ocispec.Descriptor, reference string) (ocispec.Descriptor, error) {
	if tagger, ok := target.(onceTagger); ok {
		return tagger.TagOnce(ctx, desc, reference)
	}
	held, err := target.Resolve(ctx, reference)
	if err == nil {
		return held, nil
	}
	if !errors.Is(err, errdef.ErrNotFound) {
		return ocispec.Descriptor{}, err
	}
	if err := target.Tag(ctx, desc, reference); err != nil {
		return ocispec.Descriptor{}, err
	}
	return desc, nil
}

// ResolveEach resolves reference in every store and returns what each one
// that holds it answers. A write checks a write-once tag this way, so a
// version tag a backup already holds for other content is refused before
// anything moves. Any failure other than "not found" fails the check.
func (m *Mirror) ResolveEach(ctx context.Context, reference string) ([]ocispec.Descriptor, error) {
	var held []ocispec.Descriptor
	for _, store := range m.stores {
		desc, err := store.Target.Resolve(ctx, reference)
		if errors.Is(err, errdef.ErrNotFound) {
			continue
		}
		if err != nil {
			return nil, fmt.Errorf("%s: %w", store.Name, err)
		}
		held = append(held, desc)
	}
	return held, nil
}
