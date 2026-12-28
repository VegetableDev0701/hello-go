package client

import (
	"bufio"
	"context"
	"encoding/json"
	"net/http"
	"net/url"
	"strconv"
	"strings"

	"github.com/VegetableDev0701/hello-go/api"
)

// Event types.
const (
	EventPut    = api.EventPut
	EventDelete = api.EventDelete
	EventExpire = api.EventExpire
)

// Event is one change to one key.
type Event struct {
	Type           string
	Key            []byte
	Value          []byte
	Revision       uint64
	ModRevision    uint64
	CreateRevision uint64
}

// WatchOptions select what to watch. Exactly one of Key, Prefix or
// Start/End should be set; with none, every key is watched.
type WatchOptions struct {
	Key    []byte
	Prefix []byte
	Start  []byte
	End    []byte
	// FromRevision resumes at that revision (inclusive). 0 means "from now".
	FromRevision uint64
}

// WatchResponse is one item on a watch channel: an event, or a final error.
type WatchResponse struct {
	Event Event
	Err   error
}

func (o WatchOptions) query() url.Values {
	q := url.Values{}
	switch {
	case len(o.Key) > 0:
		q.Set("key_b64", b64(o.Key))
	case len(o.Prefix) > 0:
		q.Set("prefix_b64", b64(o.Prefix))
	default:
		if len(o.Start) > 0 {
			q.Set("start_b64", b64(o.Start))
		}
		if len(o.End) > 0 {
			q.Set("end_b64", b64(o.End))
		}
	}
	return q
}

// Watch streams changes. The channel is closed when ctx ends or after a final
// WatchResponse with Err set (ErrCompacted when the stream fell behind the
// server's history; the caller should re-read and watch again). Lost
// connections are re-established transparently, resuming right after the last
// event delivered, so no change is skipped or repeated.
func (c *Client) Watch(ctx context.Context, opts WatchOptions) <-chan WatchResponse {
	out := make(chan WatchResponse, 64)
	go func() {
		defer close(out)
		next := opts.FromRevision // 0 until the first event gives us a position
		backoff := c.cfg.Backoff
		for ctx.Err() == nil {
			q := opts.query()
			if next > 0 {
				q.Set("from", strconv.FormatUint(next, 10))
			}
			resp, err := c.do(ctx, request{method: http.MethodGet, path: "/v1/watch", query: q, stream: true})
			if err != nil {
				if ctx.Err() == nil {
					send(ctx, out, WatchResponse{Err: err})
				}
				return
			}
			if resp.StatusCode != http.StatusOK {
				err := statusError(resp)
				resp.Body.Close()
				send(ctx, out, WatchResponse{Err: err})
				return
			}
			last, fatal := readStream(ctx, resp, out)
			resp.Body.Close()
			if fatal != nil {
				send(ctx, out, WatchResponse{Err: fatal})
				return
			}
			if last > 0 {
				next, backoff = last+1, c.cfg.Backoff
			}
			if err := sleep(ctx, backoff); err != nil {
				return
			}
			backoff = nextBackoff(backoff, c.cfg.MaxBackoff)
		}
	}()
	return out
}

func send(ctx context.Context, out chan<- WatchResponse, r WatchResponse) bool {
	select {
	case out <- r:
		return true
	case <-ctx.Done():
		return false
	}
}

// readStream parses SSE until the connection ends. It returns the revision of
// the last event delivered and a non-nil error when the watch must stop.
func readStream(ctx context.Context, resp *http.Response, out chan<- WatchResponse) (uint64, error) {
	br := bufio.NewReaderSize(resp.Body, 1<<16)
	var event, data string
	var last uint64
	for {
		line, err := br.ReadString('\n')
		if err != nil {
			return last, nil // connection lost: the caller reconnects
		}
		line = strings.TrimRight(line, "\r\n")
		switch {
		case line == "":
			if data != "" {
				switch event {
				case "compacted":
					return last, ErrCompacted
				default:
					var ev api.Event
					if err := json.Unmarshal([]byte(data), &ev); err == nil {
						last = ev.Revision
						e := Event{Type: ev.Type, Key: ev.Key, Value: ev.Value, Revision: ev.Revision, ModRevision: ev.ModRevision, CreateRevision: ev.CreateRevision}
						if !send(ctx, out, WatchResponse{Event: e}) {
							return last, ctx.Err()
						}
					}
				}
			}
			event, data = "", ""
		case strings.HasPrefix(line, ":"): // comment / heartbeat
		case strings.HasPrefix(line, "event: "):
			event = line[len("event: "):]
		case strings.HasPrefix(line, "data: "):
			data = line[len("data: "):]
		}
	}
}
