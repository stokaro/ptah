package agentapi

import (
	"crypto/rand"
	"encoding/hex"
	"fmt"
	"slices"
	"sync"
	"time"

	"ptah.run/internal/agentpatch"
)

// livePreview is a plan waiting for its apply.
type livePreview struct {
	token   string
	plan    *agentpatch.Plan
	expires time.Time
}

// previewStore holds the previews a session minted, oldest first.
//
// It holds at most maxLivePreviews of them. A new one takes the place of the
// oldest, because a session that only reviews patches never applies one, and no
// operation gives a preview back.
type previewStore struct {
	mu   sync.Mutex
	live []livePreview
}

// mint stores a plan behind an unguessable handle.
func (p *previewStore) mint(plan *agentpatch.Plan, expires time.Time) (string, error) {
	raw := make([]byte, 16)
	if _, err := rand.Read(raw); err != nil {
		return "", fmt.Errorf("mint preview token: %w", err)
	}
	token := hex.EncodeToString(raw)

	p.mu.Lock()
	defer p.mu.Unlock()
	if over := len(p.live) + 1 - maxLivePreviews; over > 0 {
		p.live = slices.Delete(p.live, 0, over)
	}
	p.live = append(p.live, livePreview{token: token, plan: plan, expires: expires})
	return token, nil
}

// peek finds a preview without spending its token, nil when the store has none.
func (p *previewStore) peek(token string) *livePreview {
	p.mu.Lock()
	defer p.mu.Unlock()
	at := p.index(token)
	if at < 0 {
		return nil
	}
	found := p.live[at]
	return &found
}

// take removes a preview and returns it, nil when the store has none.
//
// The removal and the answer are one step, so two calls racing on one token get
// one preview and one nil rather than the same preview twice.
func (p *previewStore) take(token string) *livePreview {
	p.mu.Lock()
	defer p.mu.Unlock()
	at := p.index(token)
	if at < 0 {
		return nil
	}
	taken := p.live[at]
	p.live = slices.Delete(p.live, at, at+1)
	return &taken
}

func (p *previewStore) index(token string) int {
	return slices.IndexFunc(p.live, func(preview livePreview) bool { return preview.token == token })
}
