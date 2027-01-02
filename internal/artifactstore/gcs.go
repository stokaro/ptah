package artifactstore

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"maps"
	"math/rand/v2"
	"net/http"
	"net/url"
	"os"
	"strconv"
	"strings"
	"time"

	"golang.org/x/oauth2"
	"golang.org/x/oauth2/google"

	"ptah.run/internal/httpguard"
)

const (
	// gcsEndpoint is the Google Cloud Storage JSON API.
	gcsEndpoint = "https://storage.googleapis.com"
	// gcsEmulatorEnv is the variable every Google Cloud Storage client reads
	// for an emulator's host and port. An emulator takes no credentials.
	gcsEmulatorEnv = "STORAGE_EMULATOR_HOST"
	// gcsScope is the narrowest OAuth scope that reads and writes objects.
	gcsScope = "https://www.googleapis.com/auth/devstorage.read_write"
	// gcsMaxUploadBytes bounds an object written in one request. The service
	// accepts larger single-request uploads, but one that fails is sent again
	// whole, and a resumable session is a second protocol to get right. A
	// migration file or a schema document is far below it.
	gcsMaxUploadBytes = 256 << 20
	// gcsMaxErrorBytes bounds the error document read from a failed request.
	gcsMaxErrorBytes = 64 << 10
	// gcsNoBucketMessage is how the service words a 404 for a bucket that
	// does not exist; a missing object reads "No such object".
	gcsNoBucketMessage = "The specified bucket does not exist"
)

// gcsBucket is a client of the Google Cloud Storage JSON API: objects.get
// with alt=media to read, objects.get to test presence, and a media upload
// to write. It is written against net/http rather than the Google client
// library, which links a gRPC stack Ptah does not otherwise need.
type gcsBucket struct {
	client   *http.Client
	endpoint string
	bucket   string
}

// openGCS connects with Application Default Credentials:
// GOOGLE_APPLICATION_CREDENTIALS, the gcloud user credentials, and the
// metadata server. STORAGE_EMULATOR_HOST points the client at an emulator
// and sends no credentials, as every Google Cloud Storage client does.
func openGCS(ctx context.Context, ref Reference) (Bucket, error) {
	if host := strings.TrimSpace(os.Getenv(gcsEmulatorEnv)); host != "" {
		endpoint := host
		if !strings.Contains(host, "://") {
			endpoint = "http://" + host
		}
		return &gcsBucket{client: &http.Client{}, endpoint: strings.TrimRight(endpoint, "/"), bucket: ref.Bucket()}, nil
	}
	credentials, err := google.FindDefaultCredentials(ctx, gcsScope)
	if err != nil {
		return nil, fmt.Errorf("%w: find Google Application Default Credentials: %w", errCredentials, err)
	}
	return &gcsBucket{
		client:   oauth2.NewClient(ctx, gcsTokenSource{source: credentials.TokenSource}),
		endpoint: gcsEndpoint,
		bucket:   ref.Bucket(),
	}, nil
}

func (b *gcsBucket) objectURL(key string, query url.Values) string {
	u := b.endpoint + "/storage/v1/b/" + url.PathEscape(b.bucket) + "/o/" + url.PathEscape(key)
	if len(query) > 0 {
		u += "?" + query.Encode()
	}
	return u
}

func (b *gcsBucket) Get(ctx context.Context, key string, maxBytes int64) ([]byte, error) {
	response, err := b.do(ctx, http.MethodGet, b.objectURL(key, url.Values{"alt": {"media"}}), nil)
	if err != nil {
		return nil, err
	}
	defer func() { _ = response.Body.Close() }()
	return readBounded(ctx, response.Body, maxBytes, key)
}

func (b *gcsBucket) Exists(ctx context.Context, key string) (bool, error) {
	response, err := b.do(ctx, http.MethodGet, b.objectURL(key, url.Values{"fields": {"name"}}), nil)
	if errors.Is(err, ErrObjectNotFound) {
		return false, nil
	}
	if err != nil {
		return false, err
	}
	_ = response.Body.Close()
	return true, nil
}

func (b *gcsBucket) Put(ctx context.Context, key string, data []byte) error {
	return b.upload(ctx, key, data, nil)
}

// PutIfAbsent sends ifGenerationMatch=0, "the object has no live version",
// which the service evaluates with the write and answers 412 when it fails.
func (b *gcsBucket) PutIfAbsent(ctx context.Context, key string, data []byte) error {
	return b.upload(ctx, key, data, url.Values{"ifGenerationMatch": {"0"}})
}

func (b *gcsBucket) List(ctx context.Context, prefix string, visit func(Object) error) error {
	query := url.Values{"prefix": {prefix}, "fields": {"items(name,size),nextPageToken"}}
	for {
		page, err := b.listPage(ctx, query)
		if err != nil {
			return err
		}
		for _, item := range page.Items {
			// The API writes a 64-bit integer as a string.
			size, err := strconv.ParseInt(item.Size, 10, 64)
			if err != nil {
				return fmt.Errorf("read the listing of %s: %s has the size %q", b.bucket, item.Name, item.Size)
			}
			if err := visit(Object{Key: item.Name, Size: size}); err != nil {
				return err
			}
		}
		if page.NextPageToken == "" {
			return nil
		}
		query.Set("pageToken", page.NextPageToken)
	}
}

// gcsListing is one page of objects.list.
type gcsListing struct {
	Items []struct {
		Name string `json:"name"`
		Size string `json:"size"`
	} `json:"items"`
	NextPageToken string `json:"nextPageToken"`
}

func (b *gcsBucket) listPage(ctx context.Context, query url.Values) (gcsListing, error) {
	response, err := b.do(ctx, http.MethodGet, b.endpoint+"/storage/v1/b/"+url.PathEscape(b.bucket)+"/o?"+query.Encode(), nil)
	if err != nil {
		return gcsListing{}, err
	}
	defer func() { _ = response.Body.Close() }()
	var page gcsListing
	if err := json.NewDecoder(io.LimitReader(response.Body, maxListingPageBytes)).Decode(&page); err != nil {
		return gcsListing{}, fmt.Errorf("read the listing of %s: %w", b.bucket, err)
	}
	return page, nil
}

func (b *gcsBucket) upload(ctx context.Context, key string, data []byte, query url.Values) error {
	if len(data) > gcsMaxUploadBytes {
		return fmt.Errorf("write %s: %d bytes is more than the %d a single Google Cloud Storage upload takes here",
			key, len(data), gcsMaxUploadBytes)
	}
	values := url.Values{"uploadType": {"media"}, "name": {key}}
	maps.Copy(values, query)
	target := b.endpoint + "/upload/storage/v1/b/" + url.PathEscape(b.bucket) + "/o?" + values.Encode()
	response, err := b.do(ctx, http.MethodPost, target, data)
	if err != nil {
		return err
	}
	_, _ = io.Copy(io.Discard, io.LimitReader(response.Body, gcsMaxErrorBytes))
	return response.Body.Close()
}

// gcsTokenSource marks a token Application Default Credentials cannot
// obtain as [errCredentials]. A token endpoint that refuses the connection
// would otherwise read as an outage of the bucket.
type gcsTokenSource struct {
	source oauth2.TokenSource
}

func (s gcsTokenSource) Token() (*oauth2.Token, error) {
	token, err := s.source.Token()
	if err != nil {
		return nil, fmt.Errorf("%w: %w", errCredentials, err)
	}
	return token, nil
}

// gcsAttempts bounds the requests one operation sends. The service asks
// clients to retry 408, 429 and server errors with exponential backoff, and
// every request this client sends is safe to repeat: a read changes nothing,
// a movable tag is the same write again, and a conditional upload that
// already landed answers 412, which the caller resolves and compares.
const gcsAttempts = 3

// gcsBackoff is the delay before the first retry; each later one doubles it.
const gcsBackoff = 200 * time.Millisecond

// do sends a request, repeating it while the service is unavailable, and
// returns the response when it succeeded, or the service's error classified
// into this package's sentinels.
func (b *gcsBucket) do(ctx context.Context, method, target string, body []byte) (*http.Response, error) {
	var err error
	for attempt := range gcsAttempts {
		if attempt > 0 {
			if waitErr := gcsWait(ctx, attempt); waitErr != nil {
				return nil, errors.Join(err, waitErr)
			}
		}
		var response *http.Response
		response, err = b.send(ctx, method, target, body)
		if err == nil {
			return response, nil
		}
		if ctx.Err() != nil || !IsUnavailable(err) {
			return nil, err
		}
	}
	return nil, err
}

// gcsWait sleeps before retry attempt, with jitter, and returns early with
// the context's error when it ends first.
func gcsWait(ctx context.Context, attempt int) error {
	delay := gcsBackoff << (attempt - 1)
	// #nosec G404 -- jitter spreads retries between clients; it guards nothing
	delay += time.Duration(rand.Int64N(int64(delay/2) + 1))
	timer := time.NewTimer(delay)
	defer timer.Stop()
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-timer.C:
		return nil
	}
}

// send sends one request.
func (b *gcsBucket) send(ctx context.Context, method, target string, body []byte) (*http.Response, error) {
	var reader io.Reader
	if body != nil {
		reader = bytes.NewReader(body)
	}
	request, err := http.NewRequestWithContext(ctx, method, target, reader)
	if err != nil {
		return nil, err
	}
	if body != nil {
		request.Header.Set("Content-Type", "application/octet-stream")
		request.ContentLength = int64(len(body))
	}
	response, err := b.client.Do(request)
	if err != nil {
		return nil, httpguard.RedactError(err)
	}
	if response.StatusCode >= 200 && response.StatusCode < 300 {
		return response, nil
	}
	defer func() { _ = response.Body.Close() }()
	return nil, gcsError(response)
}

// gcsAPIError is the service's answer to a failed request.
type gcsAPIError struct {
	Status  int
	Message string
}

func (e *gcsAPIError) Error() string {
	if e.Message == "" {
		return "Google Cloud Storage answered " + strconv.Itoa(e.Status) + " " + http.StatusText(e.Status)
	}
	return fmt.Sprintf("Google Cloud Storage answered %d %s: %s", e.Status, http.StatusText(e.Status), e.Message)
}

func gcsError(response *http.Response) error {
	payload, _ := io.ReadAll(io.LimitReader(response.Body, gcsMaxErrorBytes))
	var document struct {
		Error struct {
			Message string `json:"message"`
		} `json:"error"`
	}
	message := strings.TrimSpace(string(payload))
	if json.Unmarshal(payload, &document) == nil && document.Error.Message != "" {
		message = document.Error.Message
	}
	err := &gcsAPIError{Status: response.StatusCode, Message: message}
	switch status := response.StatusCode; {
	case status == http.StatusNotFound && strings.Contains(message, gcsNoBucketMessage):
		// Not a missing object: every key of the reference is missing, and
		// "no such tag" would send the reader to the wrong cause.
		return err
	case status == http.StatusNotFound:
		return fmt.Errorf("%w: %w", ErrObjectNotFound, err)
	case status == http.StatusPreconditionFailed:
		return fmt.Errorf("%w: %w", ErrObjectExists, err)
	case status == http.StatusRequestTimeout || unavailableStatus(status):
		return fmt.Errorf("%w: %w", ErrUnavailable, err)
	}
	return err
}
