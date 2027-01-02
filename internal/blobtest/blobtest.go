// Package blobtest serves the read half of the Amazon S3, Google Cloud Storage
// and Azure Blob Storage protocols from memory, for tests that read plain files
// out of a bucket through Ptah's own clients.
package blobtest

import (
	"cmp"
	"encoding/json"
	"encoding/xml"
	"fmt"
	"maps"
	"net/http"
	"net/http/httptest"
	"net/url"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"sync"

	qt "github.com/frankban/quicktest"
)

// Provider names one of the protocols.
type Provider string

// The protocols a [Server] speaks.
const (
	S3    Provider = "s3"
	GCS   Provider = "gs"
	Azure Provider = "azureblob"
)

// Providers are all of them, for a test that holds the clients to one answer.
func Providers() []Provider { return []Provider{S3, GCS, Azure} }

// pageSize is small, so that an ordinary fixture takes several pages.
const pageSize = 2

const bucket = "acme-files"

// Server is a running bucket.
type Server struct {
	provider Provider
	address  string

	mu      sync.Mutex
	objects map[string]string
	read    []string
	lists   int
	// listSize replaces the size of every object in a listing. Zero lists the
	// real one.
	listSize int
}

// ListSize makes every listing give each object the size bytes, as a listing
// that is older than the objects does.
func (s *Server) ListSize(bytes int) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.listSize = bytes
}

// Start serves a bucket that holds objects, keyed by object key, and points the
// environment of the provider's client at it. It stops when the test ends.
func Start(c *qt.C, provider Provider, objects map[string]string) *Server {
	c.Helper()
	server := &Server{provider: provider, objects: maps.Clone(objects)}
	running := httptest.NewServer(server)
	c.Cleanup(running.Close)
	server.address = running.URL
	dir := c.TempDir()
	for name, value := range map[string]string{
		"AWS_ACCESS_KEY_ID": "TESTKEY", "AWS_SECRET_ACCESS_KEY": "test", "AWS_SESSION_TOKEN": "", "AWS_PROFILE": "",
		"AWS_REGION": "", "AWS_DEFAULT_REGION": "", "AWS_MAX_ATTEMPTS": "1", "AWS_EC2_METADATA_DISABLED": "true",
		"AWS_CONFIG_FILE": filepath.Join(dir, "config"), "AWS_SHARED_CREDENTIALS_FILE": filepath.Join(dir, "credentials"),
		"STORAGE_EMULATOR_HOST": running.URL,
		"AZURE_STORAGE_CONNECTION_STRING": "DefaultEndpointsProtocol=http;AccountName=acmeaccount;AccountKey=a2V5;BlobEndpoint=" +
			running.URL + "/acmeaccount",
		"AZURE_STORAGE_ACCOUNT": "", "AZURE_STORAGE_KEY": "", "AZURE_STORAGE_SAS_TOKEN": "",
	} {
		c.Setenv(name, value)
	}
	return server
}

// Reference is the reference of prefix in the bucket.
func (s *Server) Reference(prefix string) string {
	reference := string(s.provider) + "://" + bucket
	if prefix != "" {
		reference += "/" + prefix
	}
	if s.provider == S3 {
		reference += "?region=us-east-1&use_path_style=true&endpoint=" + s.address
	}
	return reference
}

// Put adds or replaces an object.
func (s *Server) Put(key, contents string) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.objects[key] = contents
}

// Read lists the keys whose contents were asked for, sorted.
func (s *Server) Read() []string {
	s.mu.Lock()
	defer s.mu.Unlock()
	return slices.Sorted(slices.Values(s.read))
}

// Requests counts the listing pages and the objects that were asked for.
func (s *Server) Requests() int {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.lists + len(s.read)
}

func (s *Server) ServeHTTP(w http.ResponseWriter, request *http.Request) {
	root := map[Provider]string{
		S3: "/" + bucket, GCS: "/storage/v1/b/" + bucket + "/o", Azure: "/acmeaccount/" + bucket,
	}[s.provider]
	signature := map[Provider]string{S3: "AWS4-HMAC-SHA256 Credential=TESTKEY/", Azure: "SharedKey acmeaccount:"}[s.provider]
	path, err := url.PathUnescape(request.URL.EscapedPath())
	rest, below := strings.CutPrefix(path, root)
	switch {
	case err != nil, request.Method != http.MethodGet, !below:
		http.Error(w, "unexpected request "+request.Method+" "+request.URL.Path, http.StatusNotImplemented)
	case !strings.HasPrefix(request.Header.Get("Authorization"), signature):
		http.Error(w, "the request is not signed", http.StatusForbidden)
	case rest == "" || rest == "/":
		s.list(w, request.URL.Query())
	default:
		s.serveObject(w, strings.TrimPrefix(rest, "/"))
	}
}

func (s *Server) serveObject(w http.ResponseWriter, key string) {
	s.mu.Lock()
	s.read = append(s.read, key)
	contents, ok := s.objects[key]
	s.mu.Unlock()
	if !ok {
		http.NotFound(w, nil)
		return
	}
	w.Header().Set("Content-Length", strconv.Itoa(len(contents)))
	_, _ = w.Write([]byte(contents))
}

// list answers one page. The token of a page is the index it starts at.
func (s *Server) list(w http.ResponseWriter, query url.Values) {
	token := query.Get(map[Provider]string{S3: "continuation-token", GCS: "pageToken", Azure: "marker"}[s.provider])
	start, _ := strconv.Atoi(token)
	s.mu.Lock()
	s.lists++
	var keys []string
	for _, key := range slices.Sorted(maps.Keys(s.objects)) {
		if strings.HasPrefix(key, query.Get("prefix")) {
			keys = append(keys, key)
		}
	}
	next := ""
	page := keys[min(start, len(keys)):min(start+pageSize, len(keys))]
	if start+pageSize < len(keys) {
		next = strconv.Itoa(start + pageSize)
	}
	sizes := make(map[string]int, len(page))
	for _, key := range page {
		sizes[key] = cmp.Or(s.listSize, len(s.objects[key]))
	}
	s.mu.Unlock()

	switch s.provider {
	case GCS:
		items := make([]map[string]string, 0, len(page))
		for _, key := range page {
			items = append(items, map[string]string{"name": key, "size": strconv.Itoa(sizes[key])})
		}
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(map[string]any{"items": items, "nextPageToken": next})
	case Azure:
		var body strings.Builder
		for _, key := range page {
			fmt.Fprintf(&body, "<Blob><Name>%s</Name><Properties><Content-Length>%d</Content-Length></Properties></Blob>", escape(key), sizes[key])
		}
		w.Header().Set("Content-Type", "application/xml")
		_, _ = fmt.Fprintf(w, "<?xml version=\"1.0\"?><EnumerationResults><Blobs>%s</Blobs><NextMarker>%s</NextMarker></EnumerationResults>",
			body.String(), next)
	default:
		var body strings.Builder
		for _, key := range page {
			fmt.Fprintf(&body, "<Contents><Key>%s</Key><Size>%d</Size></Contents>", escape(key), sizes[key])
		}
		w.Header().Set("Content-Type", "application/xml")
		_, _ = fmt.Fprintf(w, "<ListBucketResult><IsTruncated>%t</IsTruncated><NextContinuationToken>%s</NextContinuationToken>%s</ListBucketResult>",
			next != "", next, body.String())
	}
}

func escape(key string) string {
	var text strings.Builder
	_ = xml.EscapeText(&text, []byte(key))
	return text.String()
}
