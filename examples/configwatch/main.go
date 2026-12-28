// Command configwatch keeps an in-memory copy of every key under a prefix up to
// date by watching it: it loads the current state, then applies changes as they
// arrive, and if it ever falls behind the server's history it simply reloads.
package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"os"
	"os/signal"
	"sort"
	"strings"
	"sync"

	"github.com/VegetableDev0701/hello-go/client"
)

func main() {
	endpoints := flag.String("endpoints", "127.0.0.1:8000", "comma-separated node addresses")
	prefix := flag.String("prefix", "config/", "keys to follow")
	flag.Parse()
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt)
	defer stop()
	cl, err := client.New(client.Config{Endpoints: strings.Split(*endpoints, ",")})
	if err != nil {
		fmt.Fprintln(os.Stderr, "configwatch:", err)
		os.Exit(1)
	}
	cfg := NewConfig(cl, *prefix)
	cfg.OnChange = func(key, value string, deleted bool) {
		if deleted {
			fmt.Printf("- %s\n", key)
		} else {
			fmt.Printf("+ %s = %s\n", key, value)
		}
	}
	if err := cfg.Run(ctx); err != nil && !errors.Is(err, context.Canceled) {
		fmt.Fprintln(os.Stderr, "configwatch:", err)
		os.Exit(1)
	}
}

// Config is a live view of the keys under a prefix.
type Config struct {
	cl     *client.Client
	prefix []byte

	mu     sync.RWMutex
	values map[string]string
	ready  chan struct{}
	once   sync.Once

	// OnChange, if set, is called for every applied change.
	OnChange func(key, value string, deleted bool)
}

// NewConfig returns a view that has not started yet.
func NewConfig(cl *client.Client, prefix string) *Config {
	return &Config{cl: cl, prefix: []byte(prefix), values: map[string]string{}, ready: make(chan struct{})}
}

// Ready is closed once the initial state has been loaded.
func (c *Config) Ready() <-chan struct{} { return c.ready }

// Get returns the current value of key.
func (c *Config) Get(key string) (string, bool) {
	c.mu.RLock()
	defer c.mu.RUnlock()
	v, ok := c.values[key]
	return v, ok
}

// Snapshot returns a sorted copy of the whole view.
func (c *Config) Snapshot() []string {
	c.mu.RLock()
	defer c.mu.RUnlock()
	out := make([]string, 0, len(c.values))
	for k, v := range c.values {
		out = append(out, k+"="+v)
	}
	sort.Strings(out)
	return out
}

// Run loads the state and then follows changes until ctx ends.
func (c *Config) Run(ctx context.Context) error {
	for ctx.Err() == nil {
		rev, err := c.load(ctx)
		if err != nil {
			return err
		}
		c.once.Do(func() { close(c.ready) })
		// Watch from just after the revision we loaded, so nothing is missed
		// between the read and the watch.
		for r := range c.cl.Watch(ctx, client.WatchOptions{Prefix: c.prefix, FromRevision: rev + 1}) {
			if r.Err != nil {
				if errors.Is(r.Err, client.ErrCompacted) {
					break // we fell behind: reload and start over
				}
				return r.Err
			}
			c.apply(r.Event)
		}
	}
	return ctx.Err()
}

// load replaces the view with the current state and returns its revision.
func (c *Config) load(ctx context.Context) (uint64, error) {
	res, err := c.cl.GetPrefix(ctx, c.prefix)
	if err != nil {
		return 0, err
	}
	fresh := make(map[string]string, len(res.KVs))
	for _, kv := range res.KVs {
		fresh[string(kv.Key)] = string(kv.Value)
	}
	c.mu.Lock()
	c.values = fresh
	c.mu.Unlock()
	return res.Revision, nil
}

func (c *Config) apply(ev client.Event) {
	key := string(ev.Key)
	c.mu.Lock()
	deleted := ev.Type != client.EventPut
	if deleted {
		delete(c.values, key)
	} else {
		c.values[key] = string(ev.Value)
	}
	c.mu.Unlock()
	if c.OnChange != nil {
		c.OnChange(key, string(ev.Value), deleted)
	}
}
