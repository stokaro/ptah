package artifactstore

import (
	"context"
	"crypto/tls"
	"crypto/x509"
	"errors"
	"io"
	"net"
	"net/url"
	"strings"

	"github.com/Azure/azure-sdk-for-go/sdk/azidentity"
	"golang.org/x/oauth2"
	"oras.land/oras-go/v2/registry/remote/errcode"
)

// errCredentials marks a failure to obtain the credential a request is
// signed with. The cause is often a network error -- an instance metadata
// endpoint that does not answer, a token endpoint that refuses the
// connection -- and without the mark that error would read as an outage of
// the store and send the read to a backup.
var errCredentials = errors.New("obtaining the credentials for the store failed")

// IsUnavailable reports whether err says a store could not be reached or
// could not answer, so that a read may move to the next store.
//
// The answer comes from a closed list, and a refusal wins over it wherever it
// sits in the chain. Unavailable means [ErrUnavailable] (a server error, 408 or
// 429 from the service), a request that timed out, a connection that could not
// be opened or that broke while reading or writing, a connection the server
// closed before it answered (io.EOF inside a *url.Error, which a TLS handshake
// cut short reports too, or the idle close net/http reports for the same EOF),
// a response cut short, and a name lookup the resolver calls temporary or that
// timed out. A certificate that does not verify, a credential that cannot be
// obtained or that the service refuses, and any other failed name lookup -- a
// host that does not resolve, an answer with no usable address -- are
// refusals: they describe the configuration, and serving the read from a
// backup would hide them. Everything else, "not found",
// "access denied" and a proxy that cannot be reached included, is an answer
// and not an outage.
//
// A canceled context is never unavailable; the caller asked to stop. A
// deadline is unavailable here because a request timeout reports it too; a
// [Mirror] tells the caller's own deadline apart by asking the caller's
// context before it asks this function.
func IsUnavailable(err error) bool {
	if err == nil || isRefusal(err) || errors.Is(err, context.Canceled) {
		return false
	}
	if errors.Is(err, ErrUnavailable) ||
		errors.Is(err, context.DeadlineExceeded) ||
		errors.Is(err, io.ErrUnexpectedEOF) {
		return true
	}
	// A body that ends is io.EOF too; only the transport's EOF, before any
	// answer, is an outage.
	if urlErr, ok := errors.AsType[*url.Error](err); ok && closedBeforeAnswer(urlErr.Err) {
		return true
	}
	if _, ok := errors.AsType[*net.DNSError](err); ok {
		// isRefusal answered for every lookup that is not temporary.
		return true
	}
	if opErr, ok := errors.AsType[*net.OpError](err); ok && unreachable(opErr) {
		return true
	}
	if registryErr, ok := errors.AsType[*errcode.ErrorResponse](err); ok {
		return unavailableStatus(registryErr.StatusCode)
	}
	return false
}

// isRefusal reports whether err carries an answer about the configuration
// that no other store can stand in for.
func isRefusal(err error) bool {
	if errors.Is(err, errCredentials) {
		return true
	}
	if _, ok := errors.AsType[x509.UnknownAuthorityError](err); ok {
		return true
	}
	if _, ok := errors.AsType[x509.CertificateInvalidError](err); ok {
		return true
	}
	if _, ok := errors.AsType[x509.HostnameError](err); ok {
		return true
	}
	if _, ok := errors.AsType[*tls.CertificateVerificationError](err); ok {
		return true
	}
	if _, ok := errors.AsType[*oauth2.RetrieveError](err); ok {
		return true
	}
	if _, ok := errors.AsType[*azidentity.AuthenticationFailedError](err); ok {
		return true
	}
	if dnsErr, ok := errors.AsType[*net.DNSError](err); ok && !dnsErr.IsTemporary && !dnsErr.IsTimeout {
		return true
	}
	return false
}

// serverClosedIdle is the text net/http gives a connection the server closed
// before the transport had registered the request on it. The transport reads
// the server's EOF as an idle close then, retries the request only on a
// reused connection, and does not export the error, so the text is the only
// way to know it.
const serverClosedIdle = "http: server closed idle connection"

// closedBeforeAnswer reports whether a transport error says the server closed
// the connection before it answered: io.EOF, or the idle close net/http
// reports for the same EOF when it reads it before the request is on the
// connection. Which of the two a closing server produces depends on timing.
func closedBeforeAnswer(err error) bool {
	if errors.Is(err, io.EOF) {
		return true
	}
	for ; err != nil; err = errors.Unwrap(err) {
		if err.Error() == serverClosedIdle {
			return true
		}
	}
	return false
}

// unreachable reports whether a network operation failed before the service
// could answer: a dial that did not connect, or a read or write that timed
// out or found the connection reset. A dial failure that is a refusal -- a
// host name that does not resolve -- never reaches here.
//
// A proxy that cannot be reached is not listed. net/http reports it as a
// "proxyconnect" operation around the dial, the outer error is the one
// errors.As finds, and a proxy is configuration rather than an outage of the
// store, so the read ends there.
func unreachable(opErr *net.OpError) bool {
	switch opErr.Op {
	case "dial":
		return true
	case "read", "write":
		return opErr.Timeout() || connectionReset(opErr)
	}
	return false
}

// redactURLQueries replaces the query of every *url.Error in err's chain,
// parameter names included, and returns err. A request URL can carry a credential in its query -- an Azure
// shared access signature is one -- and net/http prints the whole URL in a
// transport error. The errors are changed in place: each is fresh from the
// request that failed, and nothing else holds it.
func redactURLQueries(err error) error {
	redactChain(err)
	return err
}

func redactChain(err error) {
	for err != nil {
		if urlErr, ok := err.(*url.Error); ok {
			if base, _, found := strings.Cut(urlErr.URL, "?"); found {
				urlErr.URL = base + "?REDACTED"
			}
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

// RedactQuery keeps the parameter names of a URL's query and replaces every
// value, so a message still says which parameter it is about without
// repeating a secret one may hold. It reads raw as text, because a message
// about a malformed reference has to be redacted too.
func RedactQuery(raw string) string {
	base, query, found := strings.Cut(raw, "?")
	if !found {
		return raw
	}
	parameters := strings.Split(query, "&")
	for index, parameter := range parameters {
		if name, _, hasValue := strings.Cut(parameter, "="); hasValue {
			parameters[index] = name + "=REDACTED"
		}
	}
	return base + "?" + strings.Join(parameters, "&")
}
