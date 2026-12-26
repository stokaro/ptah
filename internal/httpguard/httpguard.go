// Package httpguard holds what an HTTP client of Ptah does about an address it
// was given or a server named: [SameOrigin] keeps a request at the origin the
// operator configured, and [RedactError] takes the credentials of an address
// out of the error net/http reports it in.
//
// The clients that send a credential or a person's text use it: the assist and
// embedding clients, the https:// source and the object stores.
package httpguard

import (
	"errors"
	"fmt"
	"net/http"
	"net/url"
	"strings"

	"ptah.run/internal/asciihost"
)

// maxRedirects is the most redirects one request follows, as net/http's own
// policy allows.
const maxRedirects = 10

// ErrRedirect reports a redirect [SameOrigin] refused.
var ErrRedirect = errors.New("redirect refused")

// SameOrigin is a [http.Client] CheckRedirect that follows a redirect inside
// the origin of the first request -- its scheme, host and port, compared by
// [asciihost.Origin] -- and refuses every other. net/http takes Authorization
// off a redirect to another host name and copies every other header, and
// repeats the body of a 307 or a 308, so a redirect it follows hands the
// credential or the text to a server the operator never named.
//
// The refusal wraps [ErrRedirect] and names both origins, and nothing else of
// the address.
func SameOrigin(request *http.Request, via []*http.Request) error {
	from, err := asciihost.Origin(via[0].URL)
	if err != nil {
		return fmt.Errorf("%w: %w", ErrRedirect, err)
	}
	to, err := asciihost.Origin(request.URL)
	switch {
	case err != nil:
		return fmt.Errorf("%w: %s redirects to another origin: %w", ErrRedirect, from, err)
	case to != from:
		return fmt.Errorf("%w: %s redirects to another origin, %s; configure that address if it is the one to use", ErrRedirect, from, to)
	case len(via) >= maxRedirects:
		return fmt.Errorf("%w: %s redirected %d times", ErrRedirect, from, len(via))
	}
	return nil
}

// shownInstead stands where [RedactError] took a value out.
const shownInstead = "REDACTED"

// locationRefusal starts the text net/http gives a Location it cannot parse,
// which it quotes whole.
const locationRefusal = "failed to parse Location header"

// RedactError takes the user info, the query and the fragment of the address
// out of every *url.Error in err's chain, parameter names included, and returns
// err. A request URL can carry a credential in its query -- an Azure shared
// access signature is one, and so is the presigned URL a download redirects to
// -- and net/http prints the whole URL in a transport error. A Location that
// does not parse goes whole, since nothing says where its credential is.
//
// The errors are changed in place: each is fresh from the request that failed,
// and nothing else holds it.
func RedactError(err error) error {
	redactChain(err)
	return err
}

func redactChain(err error) {
	for err != nil {
		if urlErr, ok := err.(*url.Error); ok {
			redact(urlErr)
		}
		switch wrapper := err.(type) {
		case interface{ Unwrap() []error }:
			for _, inner := range wrapper.Unwrap() {
				redactChain(inner)
			}
			return
		case interface{ Unwrap() error }:
			err = wrapper.Unwrap()
		default:
			return
		}
	}
}

// redact is [RedactError] for one error of the chain.
func redact(urlErr *url.Error) {
	address, _, hasFragment := strings.Cut(urlErr.URL, "#")
	base, _, hasQuery := strings.Cut(address, "?")
	if scheme, rest, found := strings.Cut(base, "://"); found {
		authority, path, hasPath := strings.Cut(rest, "/")
		if at := strings.LastIndex(authority, "@"); at >= 0 {
			authority = shownInstead + authority[at:]
		}
		base = scheme + "://" + authority
		if hasPath {
			base += "/" + path
		}
	}
	if hasQuery {
		base += "?" + shownInstead
	}
	if hasFragment {
		base += "#" + shownInstead
	}
	urlErr.URL = base
	if urlErr.Err != nil && strings.HasPrefix(urlErr.Err.Error(), locationRefusal) {
		urlErr.Err = errors.New(locationRefusal + " of the answer")
	}
}
