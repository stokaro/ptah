// Package providerpage checks progress across a sequence of provider replies.
package providerpage

import (
	"fmt"

	"ptah.run/provider-sdk/provider"
)

// Progress belongs to one read. A validator for a single exchange can see
// the request token, but only the caller can detect a cycle of several pages.
type Progress struct {
	seen map[string]struct{}
}

// Advance checks an unfinished page before the caller consumes it.
// Tokens are opaque and stay out of errors.
func (p *Progress) Advance(kind string, rows int, next string) error {
	if _, seen := p.seen[next]; rows == 0 || next == "" || seen {
		return fmt.Errorf("%w: unfinished %s page must contain rows and advance its token", provider.ErrProtocol, kind)
	}
	if p.seen == nil {
		p.seen = make(map[string]struct{})
	}
	p.seen[next] = struct{}{}
	return nil
}
