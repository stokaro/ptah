//go:build integration

package integration_test

import (
	"bytes"
	"context"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"slices"
	"strconv"
	"sync"
	"testing"
	"time"

	qt "github.com/frankban/quicktest"

	"ptah.run/internal/dbtarget"
)

// TestInferenceBatchBytesLimitsOneRequestE2E measures the limit at the provider.
// The three rows fit one request by their number, so only the byte limit can
// split them.
func TestInferenceBatchBytesLimitsOneRequestE2E(t *testing.T) {
	c := qt.New(t)
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Minute)
	defer cancel()
	db, dbName := freshSnapshotDatabase(c, ctx, dbtarget.URL(t, dbtarget.TimescaleDB), "ptah_batch_bytes")
	seedCLIArticles(c, ctx, db)
	recorder := &requestSizes{next: embeddingsHandler(c)}
	endpoint := httptest.NewServer(recorder)
	defer endpoint.Close()
	specPath := writeCLISpec(c, endpoint.URL)
	address := []string{"--spec", specPath, "--db-url", dbName}

	runInference(c, ctx, append([]string{"prepare", "--run-id", "whole"}, address...)...)
	refused, err := runInferenceExpectingFailure(c, ctx,
		append([]string{"backfill", "--run-id", "whole", "--batch-inputs", "10", "--batch-bytes", "5"}, address...)...)
	c.Assert(err, qt.ErrorMatches, `(?s).*the input for key \[1\] is \d+ bytes and no batch may exceed 5.*`, qt.Commentf("%s", refused))
	c.Assert(recorder.take(), qt.HasLen, 0)

	const limit = 40
	output := runInference(c, ctx,
		append([]string{"backfill", "--run-id", "whole", "--batch-inputs", "10", "--batch-bytes", strconv.Itoa(limit)}, address...)...)
	c.Assert(output, qt.Contains, "3 embedded")
	split := recorder.take()
	c.Assert(len(split) > 1, qt.IsTrue, qt.Commentf("request sizes %v", split))
	c.Assert(slices.Max(split) <= limit, qt.IsTrue, qt.Commentf("request sizes %v", split))
	total := 0
	for _, size := range split {
		total += size
	}
	// The control: together the inputs are above the limit, so one request would
	// have broken it.
	c.Assert(total > limit, qt.IsTrue, qt.Commentf("request sizes %v", split))
}

// requestSizes records the input bytes of every request an endpoint receives.
type requestSizes struct {
	next  http.Handler
	mu    sync.Mutex
	sizes []int
}

// ServeHTTP records one request and hands it on.
func (r *requestSizes) ServeHTTP(writer http.ResponseWriter, request *http.Request) {
	body, _ := io.ReadAll(request.Body)
	var inputs struct {
		Input []string `json:"input"`
	}
	_ = json.Unmarshal(body, &inputs)
	size := 0
	for _, input := range inputs.Input {
		size += len(input)
	}
	r.mu.Lock()
	r.sizes = append(r.sizes, size)
	r.mu.Unlock()
	request.Body = io.NopCloser(bytes.NewReader(body))
	r.next.ServeHTTP(writer, request)
}

// take returns the sizes recorded so far and forgets them.
func (r *requestSizes) take() []int {
	r.mu.Lock()
	defer r.mu.Unlock()
	taken := r.sizes
	r.sizes = nil
	return taken
}
