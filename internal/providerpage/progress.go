// Package providerpage checks progress across a sequence of provider replies.
package providerpage

import (
	"fmt"

	"ptah.run/provider-sdk/provider"
)

// MaxEmptyPages is how many pages without a row one read accepts in a row. A
// provider may answer a range whose rows are deleted with an empty page and a
// fresh token. Fresh tokens alone never end a read, so a run of empty pages
// longer than this is taken for an endless one.
const MaxEmptyPages = 1000

// Progress belongs to one read. A validator for a single exchange can see
// the request token, but only the caller can detect a cycle of several pages
// and a run of empty ones.
type Progress struct {
	seen  map[string]struct{}
	empty int
}

// Advance checks an unfinished page before the caller consumes it: its token is
// one that no earlier page of the read returned, and no more than
// [MaxEmptyPages] pages in a row hold no row. Tokens are opaque and stay out of
// errors.
func (p *Progress) Advance(kind string, rows int, next string) error {
	if _, seen := p.seen[next]; next == "" || seen {
		return fmt.Errorf("%w: unfinished %s page repeats the token of an earlier page", provider.ErrProtocol, kind)
	}
	p.empty++
	if rows > 0 {
		p.empty = 0
	}
	if p.empty > MaxEmptyPages {
		return fmt.Errorf("%w: the provider returned more than %d %s pages in a row without a row", provider.ErrProtocol, MaxEmptyPages, kind)
	}
	if p.seen == nil {
		p.seen = make(map[string]struct{})
	}
	p.seen[next] = struct{}{}
	return nil
}
