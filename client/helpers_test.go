package client

import (
	"fmt"
	"net/http"
	"sync/atomic"
	"testing"
	"time"

	"github.com/VegetableDev0701/hello-go/internal/testcluster"
)

func newClient(t *testing.T, c *testcluster.Cluster, mod func(*Config)) *Client {
	t.Helper()
	cfg := Config{Endpoints: c.Endpoints(), Backoff: 10 * time.Millisecond, MaxBackoff: 100 * time.Millisecond, RequestTimeout: 3 * time.Second}
	if mod != nil {
		mod(&cfg)
	}
	cl, err := New(cfg)
	if err != nil {
		t.Fatal(err)
	}
	return cl
}

func keyN(i int) []byte { return []byte(fmt.Sprintf("key-%04d", i)) }

// flakyTransport delivers a request and then loses the reply, the failure that
// makes retries dangerous for non-idempotent systems.
type flakyTransport struct {
	next    http.RoundTripper
	dropFor func(*http.Request) bool // which requests lose their reply
	budget  atomic.Int64             // how many replies to lose in total
	dropped atomic.Int64
}

func (f *flakyTransport) RoundTrip(r *http.Request) (*http.Response, error) {
	resp, err := f.next.RoundTrip(r)
	if err != nil {
		return nil, err
	}
	if f.dropFor(r) && f.budget.Add(-1) >= 0 {
		resp.Body.Close()
		f.dropped.Add(1)
		return nil, fmt.Errorf("simulated connection reset after the request was delivered")
	}
	return resp, nil
}

func waitFor(t *testing.T, what string, cond func() bool) {
	t.Helper()
	deadline := time.Now().Add(10 * time.Second)
	for time.Now().Before(deadline) {
		if cond() {
			return
		}
		time.Sleep(10 * time.Millisecond)
	}
	t.Fatalf("timed out waiting for %s", what)
}
