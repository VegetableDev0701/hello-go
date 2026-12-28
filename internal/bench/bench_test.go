package bench

import (
	"context"
	"fmt"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/VegetableDev0701/hello-go/client"
	"github.com/VegetableDev0701/hello-go/internal/testcluster"
)

func cfgFor(c *testcluster.Cluster, workload string) Config {
	return Config{Endpoints: c.Endpoints(), Workload: workload, Ops: 120, Concurrency: 4, ValueSize: 64, KeySpace: 50, Seed: 1}
}

func mustRun(t *testing.T, cfg Config) *Result {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()
	res, err := Run(ctx, cfg)
	if err != nil {
		t.Fatal(err)
	}
	if res.Errors != 0 {
		t.Fatalf("%d errors, first: %s", res.Errors, res.FirstErr)
	}
	return res
}

func TestFillWritesEveryKeyOnce(t *testing.T) {
	c := testcluster.New(t, testcluster.Options{})
	cfg := cfgFor(c, Fill)
	cfg.Ops, cfg.KeySpace = 100, 100
	res := mustRun(t, cfg)
	if res.Ops != 100 || res.Latency.Count != 100 || res.OpsPerSec <= 0 {
		t.Fatalf("result %+v", res)
	}
	cl, _ := client.New(client.Config{Endpoints: c.Endpoints()})
	got, err := cl.GetPrefix(context.Background(), []byte("bench/"))
	if err != nil || len(got.KVs) != 100 {
		t.Fatalf("%d keys written, err %v", len(got.KVs), err)
	}
	if len(got.KVs[0].Value) != 64 {
		t.Fatalf("value size %d", len(got.KVs[0].Value))
	}
}

func TestReadPrefillsThenReads(t *testing.T) {
	c := testcluster.New(t, testcluster.Options{})
	res := mustRun(t, cfgFor(c, Read))
	if res.Ops != 120 || res.Latency.P99 <= 0 {
		t.Fatalf("result %+v", res)
	}
	// With -NoPrefill nothing exists to read, so every read is a miss error.
	cfg := cfgFor(testcluster.New(t, testcluster.Options{}), Read)
	cfg.NoPrefill = true
	res, err := Run(context.Background(), cfg)
	if err != nil || res.Errors != 120 {
		t.Fatalf("reads of absent keys: %+v %v", res, err)
	}
}

func TestMixedAndOverwrite(t *testing.T) {
	c := testcluster.New(t, testcluster.Options{})
	for _, w := range []string{Mixed, Overwrite} {
		cfg := cfgFor(c, w)
		cfg.ReadRatio = 0.7
		if res := mustRun(t, cfg); res.Ops != 120 {
			t.Fatalf("%s: %d ops", w, res.Ops)
		}
	}
	cfg := cfgFor(c, Mixed)
	cfg.Serializable = true
	if res := mustRun(t, cfg); res.Ops != 120 {
		t.Fatalf("serializable mixed: %d ops", res.Ops)
	}
}

// Every successful increment must be reflected exactly once in the counter,
// however many workers fought over it.
func TestCASCounterIsExact(t *testing.T) {
	c := testcluster.New(t, testcluster.Options{})
	cfg := cfgFor(c, CAS)
	cfg.Ops, cfg.Concurrency = 160, 8
	res := mustRun(t, cfg)
	if res.Ops != 160 {
		t.Fatalf("ops = %d", res.Ops)
	}
	if got := res.Notes["final counter"]; got != "160" {
		t.Fatalf("counter = %q after %d successful increments: updates were lost or duplicated", got, res.Ops)
	}
}

func TestWatchMeasuresDeliveryLatency(t *testing.T) {
	c := testcluster.New(t, testcluster.Options{})
	cfg := cfgFor(c, Watch)
	cfg.Ops, cfg.Watchers = 60, 3
	res := mustRun(t, cfg)
	if res.Ops != 60 {
		t.Fatalf("writes = %d", res.Ops)
	}
	if res.Latency.Count != 60*3 {
		t.Fatalf("recorded %d deliveries, want %d (every watcher sees every write)", res.Latency.Count, 60*3)
	}
	if res.Latency.P50 <= 0 || res.Latency.P50 > 5*time.Second {
		t.Fatalf("implausible delivery latency %v", res.Latency.P50)
	}
	if !strings.Contains(res.Notes["events delivered"], "180 of 180") {
		t.Fatalf("notes %v", res.Notes)
	}
}

func TestDurationBoundedRun(t *testing.T) {
	c := testcluster.New(t, testcluster.Options{})
	cfg := cfgFor(c, Overwrite)
	cfg.Ops, cfg.Duration = 0, 600*time.Millisecond
	start := time.Now()
	res := mustRun(t, cfg)
	if took := time.Since(start); took > 5*time.Second {
		t.Fatalf("a 600ms run took %v", took)
	}
	if res.Ops < 5 {
		t.Fatalf("only %d ops in the window", res.Ops)
	}
}

func TestCancellationEndsTheRunWithoutErrors(t *testing.T) {
	c := testcluster.New(t, testcluster.Options{})
	cfg := cfgFor(c, Overwrite)
	cfg.Ops = 0
	cfg.Duration = time.Hour
	ctx, cancel := context.WithTimeout(context.Background(), 500*time.Millisecond)
	defer cancel()
	res, err := Run(ctx, cfg)
	if err != nil || res.Errors != 0 || res.Ops == 0 {
		t.Fatalf("res %+v err %v: an interrupted operation must not count as an error", res, err)
	}
}

func TestConfigValidation(t *testing.T) {
	cases := map[string]Config{
		"unknown workload": {Endpoints: []string{"x:1"}, Workload: "explode"},
		"no endpoints":     {Workload: Fill},
		"bad read ratio":   {Endpoints: []string{"x:1"}, Workload: Mixed, ReadRatio: 1.5},
	}
	for name, cfg := range cases {
		if _, err := Run(context.Background(), cfg); err == nil {
			t.Errorf("%s: accepted", name)
		}
	}
}

func TestDefaultsAreFilled(t *testing.T) {
	cfg := Config{Endpoints: []string{"x:1"}, Workload: Mixed}
	if err := cfg.fill(); err != nil {
		t.Fatal(err)
	}
	if cfg.Ops != 1000 || cfg.Concurrency != 8 || cfg.ValueSize != 128 || cfg.KeySpace != 10000 || cfg.ReadRatio != 0.5 || cfg.Watchers != 4 || cfg.Seed == 0 {
		t.Fatalf("defaults: %+v", cfg)
	}
	f := Config{Endpoints: []string{"x:1"}, Workload: Fill, Ops: 30, KeySpace: 500}
	_ = f.fill()
	if f.KeySpace != 30 {
		t.Fatalf("a fill of 30 ops should shrink the key space to 30, got %d", f.KeySpace)
	}
}

func TestResultString(t *testing.T) {
	r := &Result{Workload: "x", Ops: 5, Notes: map[string]string{"k": "v"}, FirstErr: "boom"}
	s := r.String()
	for _, want := range []string{"x: 5 ops", "k: v", "first error: boom"} {
		if !strings.Contains(s, want) {
			t.Errorf("%q missing from %q", want, s)
		}
	}
}

func TestStartLocalRunsAWorkingCluster(t *testing.T) {
	l, err := StartLocal(3)
	if err != nil {
		t.Fatal(err)
	}
	res, err := Run(context.Background(), Config{Endpoints: l.Endpoints, Workload: Fill, Ops: 40, Concurrency: 4})
	if err != nil || res.Errors != 0 || res.Ops != 40 {
		t.Fatalf("workload on the local cluster: %+v %v", res, err)
	}
	dir := l.dir
	l.Stop()
	if _, err := os.Stat(dir); !os.IsNotExist(err) {
		t.Fatalf("data directory %s not removed: %v", dir, err)
	}
	if _, err := StartLocal(0); err == nil {
		t.Fatal("a zero-node cluster was accepted")
	}
	_ = fmt.Sprint
}
