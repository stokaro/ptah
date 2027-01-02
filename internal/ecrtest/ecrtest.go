// Package ecrtest stands in for a private Amazon ECR registry in tests: the
// registry, which asks for a login, and the two AWS APIs that lead to one.
//
// The host of an ecr:// reference is an address in AWS, so nothing local can
// answer under it. [Start] replaces the transport Ptah's registry clients share
// for the time of the test, sends what is addressed to [Host] to an in-process
// registry, and points the AWS configuration at an in-process ECR and STS API.
package ecrtest

import (
	"encoding/base64"
	"fmt"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"regexp"
	"slices"
	"sync"
	"time"

	qt "github.com/frankban/quicktest"
	"oras.land/oras-go/v2/registry/remote/retry"

	"ptah.run/internal/ociregistrytest"
)

const (
	// Host is the registry host the references of a test name.
	Host = "123456789012.dkr.ecr.us-east-1.amazonaws.com"
	// AccessKeyID is the access key ID the environment of the test holds.
	AccessKeyID = "TESTKEYENVIRONMENT"
	// RoleAccessKeyID is the access key ID STS answers for an assumed role.
	RoleAccessKeyID = "TESTKEYASSUMEDROLE"

	password = "ecr-password"
)

// Server is a running registry with its AWS APIs.
type Server struct {
	registry *ociregistrytest.Registry

	mu         sync.Mutex
	identities []string
	roles      []string
	insecure   int
	refusal    string
}

var signedBy = regexp.MustCompile(`Credential=([A-Z]+)/[0-9]{8}/us-east-1/ecr/aws4_request`)

// Start serves an empty registry holding repository and stops it, and restores
// the transport, when the test ends. The test must not run in parallel with
// another one of its package: the transport and the environment belong to the
// process.
func Start(c *qt.C, repository string) *Server {
	c.Helper()
	server := &Server{registry: ociregistrytest.Start(c, repository)}
	server.registry.EnableIndex()

	ecrAPI := httptest.NewServer(http.HandlerFunc(server.serveECR))
	c.Cleanup(ecrAPI.Close)
	stsAPI := httptest.NewServer(http.HandlerFunc(server.serveSTS))
	c.Cleanup(stsAPI.Close)

	previous := retry.DefaultClient.Transport
	retry.DefaultClient.Transport = server
	c.Cleanup(func() { retry.DefaultClient.Transport = previous })

	dir := c.TempDir()
	for name, value := range map[string]string{
		"AWS_ENDPOINT_URL_ECR": ecrAPI.URL, "AWS_ENDPOINT_URL_STS": stsAPI.URL, "AWS_ENDPOINT_URL": "",
		"AWS_IGNORE_CONFIGURED_ENDPOINT_URLS": "", "AWS_ACCESS_KEY_ID": AccessKeyID, "AWS_SECRET_ACCESS_KEY": "test",
		"AWS_SESSION_TOKEN": "", "AWS_PROFILE": "", "AWS_REGION": "", "AWS_DEFAULT_REGION": "", "AWS_ROLE_ARN": "",
		"AWS_WEB_IDENTITY_TOKEN_FILE": "", "AWS_CONFIG_FILE": filepath.Join(dir, "config"),
		"AWS_SHARED_CREDENTIALS_FILE": filepath.Join(dir, "credentials"), "AWS_EC2_METADATA_DISABLED": "true",
		// No stored login answers for the registry, and none is read.
		"DOCKER_CONFIG": dir, "PTAH_OCI_CONFIG": filepath.Join(dir, "registries.json"), "PTAH_OCI_CREDENTIAL_STORE": "file",
		"PTAH_OCI_USERNAME": "", "PTAH_OCI_PASSWORD": "",
	} {
		c.Setenv(name, value)
	}
	return server
}

// Registry is the registry behind the login.
func (s *Server) Registry() *ociregistrytest.Registry { return s.registry }

// Identities lists the access key ID that signed each request for a login, in
// order.
func (s *Server) Identities() []string {
	s.mu.Lock()
	defer s.mu.Unlock()
	return slices.Clone(s.identities)
}

// Roles lists the role ARN of each AssumeRole request, in order.
func (s *Server) Roles() []string {
	s.mu.Lock()
	defer s.mu.Unlock()
	return slices.Clone(s.roles)
}

// InsecureRequests counts the requests to the registry that were not HTTPS.
func (s *Server) InsecureRequests() int {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.insecure
}

// Refuse makes the ECR API refuse every login with an AccessDeniedException
// that says message.
func (s *Server) Refuse(message string) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.refusal = message
}

// RoundTrip answers for [Host], and sends every other request on.
func (s *Server) RoundTrip(request *http.Request) (*http.Response, error) {
	if request.URL.Host != Host {
		return http.DefaultTransport.RoundTrip(request)
	}
	if request.URL.Scheme != "https" {
		s.mu.Lock()
		s.insecure++
		s.mu.Unlock()
	}
	username, given, _ := request.BasicAuth()
	if username != "AWS" || given != password {
		answer := httptest.NewRecorder()
		answer.Header().Set("Www-Authenticate", fmt.Sprintf(`Basic realm="https://%s/",service="ecr.amazonaws.com"`, Host))
		answer.WriteHeader(http.StatusUnauthorized)
		response := answer.Result()
		response.Request = request
		return response, nil
	}
	local := request.Clone(request.Context())
	local.URL.Scheme, local.URL.Host, local.Host = "http", s.registry.Host(), s.registry.Host()
	response, err := http.DefaultTransport.RoundTrip(local)
	if err == nil {
		response.Request = request
	}
	return response, err
}

func (s *Server) serveECR(w http.ResponseWriter, request *http.Request) {
	match := signedBy.FindStringSubmatch(request.Header.Get("Authorization"))
	if match == nil || request.Header.Get("X-Amz-Target") != "AmazonEC2ContainerRegistry_V20150921.GetAuthorizationToken" {
		http.Error(w, "not a signed GetAuthorizationToken request", http.StatusBadRequest)
		return
	}
	s.mu.Lock()
	s.identities = append(s.identities, match[1])
	refusal := s.refusal
	s.mu.Unlock()
	w.Header().Set("Content-Type", "application/x-amz-json-1.1")
	if refusal != "" {
		w.WriteHeader(http.StatusBadRequest)
		_, _ = fmt.Fprintf(w, `{"__type":"AccessDeniedException","Message":%q}`, refusal)
		return
	}
	token := base64.StdEncoding.EncodeToString([]byte("AWS:" + password))
	_, _ = fmt.Fprintf(w, `{"authorizationData":[{"authorizationToken":%q,"expiresAt":%d,"proxyEndpoint":"https://%s"}]}`,
		token, time.Now().Add(12*time.Hour).Unix(), Host)
}

func (s *Server) serveSTS(w http.ResponseWriter, request *http.Request) {
	s.mu.Lock()
	s.roles = append(s.roles, request.FormValue("RoleArn"))
	s.mu.Unlock()
	w.Header().Set("Content-Type", "text/xml")
	_, _ = fmt.Fprintf(w, `<AssumeRoleResponse xmlns="https://sts.amazonaws.com/doc/2011-06-15/"><AssumeRoleResult><Credentials>`+
		`<AccessKeyId>%s</AccessKeyId><SecretAccessKey>role</SecretAccessKey><SessionToken>session</SessionToken><Expiration>%s</Expiration>`+
		`</Credentials></AssumeRoleResult></AssumeRoleResponse>`,
		RoleAccessKeyID, time.Now().Add(time.Hour).UTC().Format(time.RFC3339))
}
