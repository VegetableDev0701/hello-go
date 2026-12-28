// Package bench drives load against a cluster and reports throughput and
// latency percentiles. Each worker has its own client session and histogram, so
// measuring adds no contention.
package bench

import (
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"math/rand"
	"sync"
	"sync/atomic"
	"time"

	"github.com/VegetableDev0701/hello-go/client"
	"github.com/VegetableDev0701/hello-go/internal/histogram"
)

// Workloads.
const (
	Fill      = "fill"      // write KeySpace distinct keys once, in order
	Overwrite = "overwrite" // write random keys
	Read      = "read"      // read random keys (the key space is filled first)
	Mixed     = "mixed"     // reads and writes in ReadRatio proportion
	CAS       = "cas"       // contended compare-and-set increments
	Watch     = "watch"     // write while watchers measure delivery latency
)

// Workloads lists the valid names.
var Workloads = []string{Fill, Overwrite, Read, Mixed, CAS, Watch}

// Config describes one run.
type Config struct {
	Endpoints []string
	Token     string
	Workload  string

	// Ops is the number of operations to perform; Duration bounds the run in
	// time instead. When both are set the first limit reached ends the run.
	Ops      int
	Duration time.Duration

	Concurrency  int
	ValueSize    int
	KeySpace     int
	ReadRatio    float64 // for Mixed, in [0, 1]
	Watchers     int     // for Watch
	Serializable bool    // reads may be served by followers
	Seed         int64
	// NoPrefill skips the unmeasured fill that Read and Mixed do first.
	NoPrefill bool
}

func (c *Config) fill() error {
	valid := false
	for _, w := range Workloads {
		valid = valid || w == c.Workload
	}
	if !valid {
		return fmt.Errorf("unknown workload %q (want one of %v)", c.Workload, Workloads)
	}
	if len(c.Endpoints) == 0 {
		return errors.New("at least one endpoint is required")
	}
	if c.Ops <= 0 && c.Duration <= 0 {
		c.Ops = 1000
	}
	if c.Concurrency <= 0 {
		c.Concurrency = 8
	}
	if c.ValueSize <= 0 {
		c.ValueSize = 128
	}
	if c.KeySpace <= 0 {
		c.KeySpace = 10000
	}
	if c.Workload == Fill && c.Ops > 0 && c.Ops < c.KeySpace {
		c.KeySpace = c.Ops
	}
	if c.ReadRatio < 0 || c.ReadRatio > 1 {
		return fmt.Errorf("read ratio %v is outside [0, 1]", c.ReadRatio)
	}
	if c.Workload == Mixed && c.ReadRatio == 0 {
		c.ReadRatio = 0.5
	}
	if c.Watchers <= 0 {
		c.Watchers = 4
	}
	if c.Seed == 0 {
		c.Seed = time.Now().UnixNano()
	}
	return nil
}

// Result is the outcome of a run.
type Result struct {
	Workload  string
	Ops       uint64 // successful operations
	Errors    uint64
	FirstErr  string
	Elapsed   time.Duration
	OpsPerSec float64
	Latency   histogram.Summary
	// Notes carries workload-specific facts, such as the final counter value.
	Notes map[string]string
}

func (r *Result) String() string {
	s := fmt.Sprintf("%s: %d ops in %v (%.0f ops/s), %d errors\n  latency %s",
		r.Workload, r.Ops, r.Elapsed.Round(time.Millisecond), r.OpsPerSec, r.Errors, r.Latency)
	for k, v := range r.Notes {
		s += fmt.Sprintf("\n  %s: %s", k, v)
	}
	if r.FirstErr != "" {
		s += "\n  first error: " + r.FirstErr
	}
	return s
}

func keyOf(i int) []byte { return []byte(fmt.Sprintf("bench/%010d", i)) }

// worker state shared by all goroutines of a run.
type run struct {
	cfg     Config
	cl      *client.Client
	ctx     context.Context
	budget  atomic.Int64 // remaining ops; negative means unlimited
	errs    atomic.Uint64
	firstMu sync.Mutex
	first   string
	counter atomic.Int64 // next fill index
}

func (r *run) take() bool {
	if r.ctx.Err() != nil {
		return false
	}
	if r.cfg.Ops <= 0 {
		return true
	}
	return r.budget.Add(-1) >= 0
}

func (r *run) fail(err error) {
	r.errs.Add(1)
	r.firstMu.Lock()
	if r.first == "" {
		r.first = err.Error()
	}
	r.firstMu.Unlock()
}

func value(rnd *rand.Rand, size int) []byte {
	v := make([]byte, size)
	rnd.Read(v)
	return v
}

// Run executes the configured workload and returns its measurements.
func Run(ctx context.Context, cfg Config) (*Result, error) {
	if err := cfg.fill(); err != nil {
		return nil, err
	}
	cl, err := client.New(client.Config{Endpoints: cfg.Endpoints, Token: cfg.Token, Concurrency: cfg.Concurrency + 2})
	if err != nil {
		return nil, err
	}
	if cfg.Workload == Read || cfg.Workload == Mixed {
		if !cfg.NoPrefill {
			if err := prefill(ctx, cl, cfg); err != nil {
				return nil, fmt.Errorf("prefill: %w", err)
			}
		}
	}
	if cfg.Duration > 0 {
		var cancel context.CancelFunc
		ctx, cancel = context.WithTimeout(ctx, cfg.Duration)
		defer cancel()
	}
	r := &run{cfg: cfg, cl: cl, ctx: ctx}
	r.budget.Store(int64(cfg.Ops))

	if cfg.Workload == Watch {
		return runWatch(r)
	}
	if cfg.Workload == CAS {
		if _, err := cl.Put(ctx, []byte("bench/counter"), []byte("0")); err != nil {
			return nil, fmt.Errorf("creating the counter: %w", err)
		}
	}
	hists := make([]*histogram.Histogram, cfg.Concurrency)
	var wg sync.WaitGroup
	start := time.Now()
	for w := 0; w < cfg.Concurrency; w++ {
		hists[w] = histogram.New()
		wg.Add(1)
		go func(w int) {
			defer wg.Done()
			r.worker(w, hists[w])
		}(w)
	}
	wg.Wait()
	elapsed := time.Since(start)

	total := histogram.New()
	for _, h := range hists {
		total.Merge(h)
	}
	res := &Result{
		Workload: cfg.Workload, Ops: total.Count(), Errors: r.errs.Load(), FirstErr: r.first,
		Elapsed: elapsed, Latency: total.Summarize(), Notes: map[string]string{},
	}
	if elapsed > 0 {
		res.OpsPerSec = float64(res.Ops) / elapsed.Seconds()
	}
	if cfg.Workload == CAS {
		vctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()
		if kv, err := cl.Get(vctx, []byte("bench/counter")); err == nil {
			res.Notes["final counter"] = string(kv.Value)
		}
	}
	return res, nil
}

func prefill(ctx context.Context, cl *client.Client, cfg Config) error {
	rnd := rand.New(rand.NewSource(cfg.Seed))
	sem := make(chan struct{}, cfg.Concurrency)
	var wg sync.WaitGroup
	var firstErr atomic.Pointer[error]
	for i := 0; i < cfg.KeySpace && firstErr.Load() == nil; i++ {
		sem <- struct{}{}
		wg.Add(1)
		v := value(rnd, cfg.ValueSize)
		go func(i int) {
			defer func() { <-sem; wg.Done() }()
			if _, err := cl.Put(ctx, keyOf(i), v); err != nil {
				firstErr.CompareAndSwap(nil, &err)
			}
		}(i)
	}
	wg.Wait()
	if e := firstErr.Load(); e != nil {
		return *e
	}
	return nil
}

func (r *run) worker(id int, h *histogram.Histogram) {
	rnd := rand.New(rand.NewSource(r.cfg.Seed + int64(id)*7919))
	var getOpts []client.GetOption
	if r.cfg.Serializable {
		getOpts = append(getOpts, client.Serializable())
	}
	for r.take() {
		var err error
		t0 := time.Now()
		switch r.cfg.Workload {
		case Fill:
			i := int(r.counter.Add(1)) - 1
			if i >= r.cfg.KeySpace && r.cfg.Ops == 0 {
				i %= r.cfg.KeySpace
			}
			_, err = r.cl.Put(r.ctx, keyOf(i), value(rnd, r.cfg.ValueSize))
		case Overwrite:
			_, err = r.cl.Put(r.ctx, keyOf(rnd.Intn(r.cfg.KeySpace)), value(rnd, r.cfg.ValueSize))
		case Read:
			_, err = r.cl.Get(r.ctx, keyOf(rnd.Intn(r.cfg.KeySpace)), getOpts...)
		case Mixed:
			k := keyOf(rnd.Intn(r.cfg.KeySpace))
			if rnd.Float64() < r.cfg.ReadRatio {
				_, err = r.cl.Get(r.ctx, k, getOpts...)
			} else {
				_, err = r.cl.Put(r.ctx, k, value(rnd, r.cfg.ValueSize))
			}
		case CAS:
			err = r.increment()
		}
		if err != nil {
			if r.ctx.Err() != nil {
				return // the run ended; an interrupted operation is not an error
			}
			r.fail(err)
			continue
		}
		h.Record(time.Since(t0))
	}
}

// increment adds one to the shared counter with optimistic concurrency, retrying
// when another worker got there first. The measured latency covers the retries.
func (r *run) increment() error {
	key := []byte("bench/counter")
	for {
		kv, err := r.cl.Get(r.ctx, key)
		if err != nil {
			return err
		}
		var n int64
		fmt.Sscan(string(kv.Value), &n)
		_, err = r.cl.Put(r.ctx, key, []byte(fmt.Sprint(n+1)), client.IfModRevision(kv.ModRevision))
		if err == nil {
			return nil
		}
		if !errors.Is(err, client.ErrPreconditionFailed) {
			return err
		}
	}
}

// runWatch measures how long a change takes to reach watchers: values carry the
// time they were sent, and each watcher records the lag when the event arrives.
func runWatch(r *run) (*Result, error) {
	cfg := r.cfg
	wctx, stopWatchers := context.WithCancel(r.ctx)
	defer stopWatchers()
	prefix := []byte(fmt.Sprintf("bench/watch/%d/", cfg.Seed))
	hists := make([]*histogram.Histogram, cfg.Watchers)
	var ready, done sync.WaitGroup
	var delivered atomic.Uint64
	for w := 0; w < cfg.Watchers; w++ {
		hists[w] = histogram.New()
		ready.Add(1)
		done.Add(1)
		go func(h *histogram.Histogram) {
			defer done.Done()
			ch := r.cl.Watch(wctx, client.WatchOptions{Prefix: prefix})
			ready.Done()
			for resp := range ch {
				if resp.Err != nil {
					return
				}
				if len(resp.Event.Value) >= 8 {
					sent := int64(binary.BigEndian.Uint64(resp.Event.Value))
					h.Record(time.Duration(time.Now().UnixNano() - sent))
					delivered.Add(1)
				}
			}
		}(hists[w])
	}
	ready.Wait()
	time.Sleep(200 * time.Millisecond) // streams attach asynchronously

	var wg sync.WaitGroup
	var writes atomic.Uint64
	start := time.Now()
	for w := 0; w < cfg.Concurrency; w++ {
		wg.Add(1)
		go func(w int) {
			defer wg.Done()
			rnd := rand.New(rand.NewSource(cfg.Seed + int64(w)))
			for r.take() {
				v := make([]byte, max(cfg.ValueSize, 8))
				rnd.Read(v)
				binary.BigEndian.PutUint64(v, uint64(time.Now().UnixNano()))
				key := append(append([]byte(nil), prefix...), fmt.Sprint(rnd.Intn(cfg.KeySpace))...)
				if _, err := r.cl.Put(r.ctx, key, v); err != nil {
					if r.ctx.Err() == nil {
						r.fail(err)
					}
					continue
				}
				writes.Add(1)
			}
		}(w)
	}
	wg.Wait()
	elapsed := time.Since(start)

	// Give in-flight events a moment to arrive, then stop the watchers.
	want := writes.Load() * uint64(cfg.Watchers)
	for deadline := time.Now().Add(5 * time.Second); delivered.Load() < want && time.Now().Before(deadline); {
		time.Sleep(20 * time.Millisecond)
	}
	stopWatchers()
	done.Wait()

	total := histogram.New()
	for _, h := range hists {
		total.Merge(h)
	}
	res := &Result{
		Workload: Watch, Ops: writes.Load(), Errors: r.errs.Load(), FirstErr: r.first, Elapsed: elapsed,
		Latency: total.Summarize(),
		Notes: map[string]string{
			"watchers":         fmt.Sprint(cfg.Watchers),
			"events delivered": fmt.Sprintf("%d of %d expected", delivered.Load(), want),
		},
	}
	if elapsed > 0 {
		res.OpsPerSec = float64(res.Ops) / elapsed.Seconds()
	}
	return res, nil
}
