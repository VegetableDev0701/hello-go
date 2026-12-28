// Package client is a Go client for the key-value cluster. It discovers the
// leader, follows redirects, retries across nodes with backoff, and makes
// every write idempotent with client sessions, so a retry after a timeout or a
// leader change never applies a command twice.
package client

import (
	"bytes"
	"context"
	"crypto/rand"
	"encoding/binary"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/VegetableDev0701/hello-go/api"
)

// Errors returned by the client.
var (
	// ErrNotFound means the key does not exist.
	ErrNotFound = errors.New("client: key not found")
	// ErrPreconditionFailed means a conditional write's condition did not hold.
	ErrPreconditionFailed = errors.New("client: precondition failed")
	// ErrCompacted means a watch fell behind the server's retained history.
	ErrCompacted = errors.New("client: watch history compacted; re-read and watch again")
	// ErrNoEndpoints means every endpoint failed.
	ErrNoEndpoints = errors.New("client: no endpoint is reachable")
)

// Config configures a Client.
type Config struct {
	// Endpoints are the nodes' client addresses ("host:port" or full URLs).
	Endpoints []string
	// Token is sent as a bearer token when set.
	Token string
	// HTTPClient overrides the HTTP client. Its redirect policy is replaced.
	HTTPClient *http.Client
	// RequestTimeout bounds one attempt. Default 10s.
	RequestTimeout time.Duration
	// MaxAttempts bounds the failed attempts of one operation (redirects to a
	// known leader are not failures). Default 12.
	MaxAttempts int
	// Backoff is the base delay between attempts; it doubles up to MaxBackoff.
	Backoff    time.Duration
	MaxBackoff time.Duration
	// Concurrency is how many writes may be in flight at once; each uses its
	// own session. Default 16.
	Concurrency int
}

func (c *Config) fill() {
	if c.RequestTimeout <= 0 {
		c.RequestTimeout = 10 * time.Second
	}
	if c.MaxAttempts <= 0 {
		c.MaxAttempts = 12
	}
	if c.Backoff <= 0 {
		c.Backoff = 50 * time.Millisecond
	}
	if c.MaxBackoff <= 0 {
		c.MaxBackoff = 2 * time.Second
	}
	if c.Concurrency <= 0 {
		c.Concurrency = 16
	}
}

// Client talks to the cluster. It is safe for concurrent use.
type Client struct {
	cfg  Config
	hc   *http.Client
	mu   sync.Mutex
	eps  []string // normalised base URLs
	pref int      // index of the endpoint to try first (the last good one)

	slots chan *session
}

// session gives one in-flight write its own client id and sequence counter.
type session struct {
	id  uint64
	seq uint64
}

// New creates a client.
func New(cfg Config) (*Client, error) {
	cfg.fill()
	if len(cfg.Endpoints) == 0 {
		return nil, errors.New("client: at least one endpoint is required")
	}
	c := &Client{cfg: cfg, slots: make(chan *session, cfg.Concurrency)}
	for _, e := range cfg.Endpoints {
		c.eps = append(c.eps, normalise(e))
	}
	hc := &http.Client{}
	if cfg.HTTPClient != nil {
		cp := *cfg.HTTPClient
		hc = &cp
	}
	// Redirects are handled here so the Authorization header survives a hop to
	// another host.
	hc.CheckRedirect = func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }
	c.hc = hc
	for i := 0; i < cfg.Concurrency; i++ {
		c.slots <- &session{id: randomID()}
	}
	return c, nil
}

func normalise(e string) string {
	e = strings.TrimRight(e, "/")
	if !strings.Contains(e, "://") {
		e = "http://" + e
	}
	return e
}

func randomID() uint64 {
	var b [8]byte
	if _, err := rand.Read(b[:]); err != nil {
		binary.BigEndian.PutUint64(b[:], uint64(time.Now().UnixNano()))
	}
	if id := binary.BigEndian.Uint64(b[:]); id != 0 {
		return id
	}
	return 1
}

// acquire takes a write session for the duration of one operation.
func (c *Client) acquire(ctx context.Context) (*session, error) {
	select {
	case s := <-c.slots:
		s.seq++
		return s, nil
	case <-ctx.Done():
		return nil, ctx.Err()
	}
}

func (c *Client) release(s *session) { c.slots <- s }

// maxRedirects bounds the redirects followed within one operation.
const maxRedirects = 32

// ---- request plumbing ----

type request struct {
	method  string
	path    string // starts with /
	query   url.Values
	body    []byte
	header  http.Header
	session *session // set for writes
	// stream disables the per-attempt timeout, for long-lived responses.
	stream bool
}

// do sends a request, retrying and redirecting as needed, and returns the first
// final response. The caller closes the body.
func (c *Client) do(ctx context.Context, rq request) (*http.Response, error) {
	var lastErr error
	order := c.endpointOrder()
	idx := 0
	redirect := ""
	hops := 0
	backoff := c.cfg.Backoff
	for attempt := 0; attempt < c.cfg.MaxAttempts; attempt++ {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		base := ""
		if redirect != "" {
			base, redirect = redirect, ""
		} else {
			base = order[idx%len(order)]
		}
		resp, err := c.once(ctx, base, rq)
		switch {
		case err != nil:
			if ctx.Err() != nil {
				return nil, ctx.Err()
			}
			lastErr = err
			idx++ // try the next node
		case resp.StatusCode == http.StatusTemporaryRedirect:
			loc := resp.Header.Get("Location")
			var apiErr api.Error
			_ = json.NewDecoder(resp.Body).Decode(&apiErr)
			resp.Body.Close()
			next := leaderBase(loc, apiErr.Leader)
			if next == "" || hops >= maxRedirects {
				lastErr = errors.New("redirect without a usable leader address")
				idx++
			} else {
				// Following a redirect is progress, not a failed attempt: a
				// follower that still names a dead leader must not exhaust the
				// retry budget before the election finishes.
				hops++
				redirect = next
				lastErr = fmt.Errorf("redirected to %s", next)
				attempt--
				continue
			}
		case retryable(resp.StatusCode):
			delay := retryAfter(resp, backoff)
			lastErr = readAPIError(resp)
			resp.Body.Close()
			if resp.StatusCode == http.StatusServiceUnavailable || resp.StatusCode == http.StatusGatewayTimeout {
				idx++
			}
			if err := sleep(ctx, delay); err != nil {
				return nil, err
			}
			backoff = nextBackoff(backoff, c.cfg.MaxBackoff)
			continue
		default:
			c.remember(base)
			return resp, nil
		}
		if err := sleep(ctx, backoff); err != nil {
			return nil, err
		}
		backoff = nextBackoff(backoff, c.cfg.MaxBackoff)
	}
	if lastErr == nil {
		lastErr = ErrNoEndpoints
	}
	return nil, fmt.Errorf("%w (last error: %v)", ErrNoEndpoints, lastErr)
}

func (c *Client) once(ctx context.Context, base string, rq request) (*http.Response, error) {
	var cancel context.CancelFunc
	if rq.stream {
		ctx, cancel = context.WithCancel(ctx)
	} else {
		ctx, cancel = context.WithTimeout(ctx, c.cfg.RequestTimeout)
	}
	u := base + rq.path
	if len(rq.query) > 0 {
		u += "?" + rq.query.Encode()
	}
	var body io.Reader
	if rq.body != nil {
		body = bytes.NewReader(rq.body)
	}
	req, err := http.NewRequestWithContext(ctx, rq.method, u, body)
	if err != nil {
		cancel()
		return nil, err
	}
	for k, vs := range rq.header {
		for _, v := range vs {
			req.Header.Add(k, v)
		}
	}
	if c.cfg.Token != "" {
		req.Header.Set("Authorization", "Bearer "+c.cfg.Token)
	}
	if rq.session != nil {
		req.Header.Set(api.HeaderClientID, strconv.FormatUint(rq.session.id, 10))
		req.Header.Set(api.HeaderSeq, strconv.FormatUint(rq.session.seq, 10))
	}
	resp, err := c.hc.Do(req)
	if err != nil {
		cancel()
		return nil, err
	}
	// Tie the timeout's lifetime to the body so streaming reads are not cut off
	// before the caller finishes with them.
	resp.Body = &cancelBody{ReadCloser: resp.Body, cancel: cancel}
	return resp, nil
}

type cancelBody struct {
	io.ReadCloser
	cancel context.CancelFunc
}

func (b *cancelBody) Close() error {
	err := b.ReadCloser.Close()
	b.cancel()
	return err
}

func (c *Client) endpointOrder() []string {
	c.mu.Lock()
	defer c.mu.Unlock()
	out := make([]string, 0, len(c.eps))
	for i := range c.eps {
		out = append(out, c.eps[(c.pref+i)%len(c.eps)])
	}
	return out
}

// remember makes base the first endpoint tried next time.
func (c *Client) remember(base string) {
	c.mu.Lock()
	defer c.mu.Unlock()
	for i, e := range c.eps {
		if e == base {
			c.pref = i
			return
		}
	}
	// A leader we only learned from a redirect becomes a known endpoint.
	c.eps = append(c.eps, base)
	c.pref = len(c.eps) - 1
}

func leaderBase(location, leaderAddr string) string {
	if location != "" {
		if u, err := url.Parse(location); err == nil && u.Host != "" {
			return u.Scheme + "://" + u.Host
		}
	}
	if leaderAddr != "" {
		return normalise(leaderAddr)
	}
	return ""
}

func retryable(code int) bool {
	switch code {
	case http.StatusServiceUnavailable, http.StatusGatewayTimeout, http.StatusTooManyRequests, http.StatusBadGateway:
		return true
	}
	return false
}

func retryAfter(resp *http.Response, fallback time.Duration) time.Duration {
	if v := resp.Header.Get("Retry-After"); v != "" {
		if secs, err := strconv.Atoi(v); err == nil && secs >= 0 {
			d := time.Duration(secs) * time.Second
			if d > 5*time.Second {
				d = 5 * time.Second
			}
			return max(d, fallback)
		}
	}
	return fallback
}

func nextBackoff(cur, max time.Duration) time.Duration {
	if cur *= 2; cur > max {
		return max
	}
	return cur
}

func sleep(ctx context.Context, d time.Duration) error {
	t := time.NewTimer(d)
	defer t.Stop()
	select {
	case <-t.C:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

// readAPIError decodes an error body; the caller closes the response.
func readAPIError(resp *http.Response) error {
	b, _ := io.ReadAll(io.LimitReader(resp.Body, 1<<20))
	var e api.Error
	if err := json.Unmarshal(b, &e); err != nil || e.Code == "" {
		return &api.Error{Code: strconv.Itoa(resp.StatusCode), Message: strings.TrimSpace(string(b))}
	}
	return &e
}

// decode reads a JSON body into v and closes it, mapping error statuses.
func decode(resp *http.Response, v any) error {
	defer resp.Body.Close()
	if resp.StatusCode/100 != 2 {
		return statusError(resp)
	}
	if v == nil {
		_, _ = io.Copy(io.Discard, resp.Body)
		return nil
	}
	return json.NewDecoder(resp.Body).Decode(v)
}

// statusError converts a non-2xx response to a typed error.
func statusError(resp *http.Response) error {
	err := readAPIError(resp)
	var ae *api.Error
	if errors.As(err, &ae) {
		switch ae.Code {
		case api.CodeNotFound:
			return ErrNotFound
		case api.CodePrecondition:
			return ErrPreconditionFailed
		case api.CodeCompacted:
			return ErrCompacted
		}
	}
	return err
}

func (c *Client) jsonRequest(method, path string, body any) (request, error) {
	b, err := json.Marshal(body)
	if err != nil {
		return request{}, err
	}
	return request{method: method, path: path, body: b, header: http.Header{"Content-Type": {"application/json"}}}, nil
}

// withSession runs f with a write session held, so retries inside f reuse the
// same sequence number.
func (c *Client) withSession(ctx context.Context, f func(*session) error) error {
	s, err := c.acquire(ctx)
	if err != nil {
		return err
	}
	defer c.release(s)
	return f(s)
}

func readAll(r io.Reader) ([]byte, error) { return io.ReadAll(io.LimitReader(r, 64<<20)) }
