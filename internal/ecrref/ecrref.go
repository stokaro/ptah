// Package ecrref reads references to private Amazon ECR repositories:
//
//	ecr://<account>.dkr.ecr.<region>.amazonaws.com/<repository>[:tag][@digest][?role_arn=<role ARN>]
//
// Such a reference names the same artifact as the oci:// reference with the
// same host and path. The scheme says how to sign in: with the AWS credential
// chain of the environment rather than with a stored registry login. It is a
// scheme of its own rather than a rule about the host name, so an oci://
// reference to ECR keeps using the credential the operator logged in with.
//
// The package reads text and contacts nothing. [ptah.run/internal/ociartifact]
// pulls and pushes through the references, and
// [ptah.run/internal/cloudtoken] gets the token.
package ecrref

import (
	"errors"
	"fmt"
	"net/url"
	"regexp"
	"strings"
)

const (
	// Scheme starts a reference to a private Amazon ECR repository.
	Scheme = "ecr://"
	// RoleParam is the query parameter that names an IAM role to assume before
	// signing in.
	RoleParam = "role_arn"
)

// ErrInvalid reports a reference this package cannot read.
var ErrInvalid = errors.New("invalid ecr:// reference")

var (
	// hostPattern matches the registry host of an AWS account. The dualstack
	// hosts under on.aws write `dkr-ecr` where the others write `dkr.ecr`. The
	// last five domains are those of the European Sovereign Cloud and of the
	// isolated partitions.
	hostPattern = regexp.MustCompile(
		`^[0-9]{12}\.dkr[.-]ecr(-fips)?\.([a-z]{2,4}(?:-[a-z]+)+-[0-9]+)\.(amazonaws\.com|amazonaws\.com\.cn|on\.aws|on\.amazonwebservices\.com\.cn` +
			`|amazonaws\.eu|c2s\.ic\.gov|sc2s\.sgov\.gov|cloud\.adc-e\.uk|csp\.hci\.ic\.gov)$`)
	rolePattern = regexp.MustCompile(`^arn:aws[a-z-]*:iam::[0-9]{12}:role/[\w+=,.@/-]{1,512}$`)
)

// SignIn says how to get a token for a registry.
type SignIn struct {
	// Registry is the registry host the token signs in to.
	Registry string
	// Region is the AWS region of the registry, read from its host.
	Region string
	// DNSSuffix is the domain of the AWS partition the registry is in.
	DNSSuffix string
	// FIPS says that the host is the registry's FIPS endpoint.
	FIPS bool
	// RoleARN is the IAM role to assume first. Empty signs in as the identity
	// the credential chain finds.
	RoleARN string
}

// Reference is a parsed reference.
type Reference struct {
	SignIn
	// Path is what follows the host: the repository, with its tag or digest
	// when the reference has one. It is empty for a reference that names the
	// registry alone.
	Path string
}

// Is reports whether raw starts with the scheme, in any letter case.
func Is(raw string) bool {
	return len(raw) >= len(Scheme) && strings.EqualFold(raw[:len(Scheme)], Scheme)
}

// Parse reads raw. Its errors wrap [ErrInvalid] and repeat neither the query
// nor the user information, which may hold a credential written by mistake.
func Parse(raw string) (Reference, error) {
	if !Is(raw) {
		return Reference{}, fmt.Errorf("%w: expected the %s prefix", ErrInvalid, Scheme)
	}
	rest, query, _ := strings.Cut(raw[len(Scheme):], "?")
	host, path, _ := strings.Cut(rest, "/")
	if strings.Contains(host, "@") {
		return Reference{}, fmt.Errorf(
			"%w: it carries credentials; Ptah signs in to Amazon ECR with the AWS credential chain", ErrInvalid)
	}
	if strings.Contains(raw, "#") {
		return Reference{}, fmt.Errorf("%w: a fragment has no meaning here", ErrInvalid)
	}
	match := hostPattern.FindStringSubmatch(host)
	if match == nil {
		return Reference{}, fmt.Errorf(
			"%w: %q is not the host of a private registry, <account>.dkr.ecr.<region>.amazonaws.com", ErrInvalid, host)
	}
	ref := Reference{
		SignIn: SignIn{Registry: host, FIPS: match[1] != "", Region: match[2], DNSSuffix: match[3]},
		Path:   strings.TrimSuffix(path, "/"),
	}
	role, err := parseRole(query)
	if err != nil {
		return Reference{}, err
	}
	ref.RoleARN = role
	return ref, nil
}

func parseRole(query string) (string, error) {
	values, err := url.ParseQuery(query)
	if err != nil {
		// The parse error can quote a part of the value.
		return "", fmt.Errorf("%w: cannot decode the query", ErrInvalid)
	}
	for name := range values {
		if name != RoleParam {
			return "", fmt.Errorf("%w: unknown query parameter %q; the supported one is %s", ErrInvalid, name, RoleParam)
		}
	}
	roles, given := values[RoleParam]
	if !given {
		return "", nil
	}
	if len(roles) != 1 || !rolePattern.MatchString(roles[0]) {
		return "", fmt.Errorf("%w: %s takes one role ARN, arn:aws:iam::<account>:role/<name>", ErrInvalid, RoleParam)
	}
	return roles[0], nil
}

// String renders the reference so that [Parse] reads the same one back.
func (r Reference) String() string {
	out := Scheme + r.Registry
	if r.Path != "" {
		out += "/" + r.Path
	}
	if r.RoleARN != "" {
		// An ARN needs no other escape in a query, where a plus is a space.
		out += "?" + RoleParam + "=" + strings.ReplaceAll(r.RoleARN, "+", "%2B")
	}
	return out
}
