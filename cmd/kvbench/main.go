// Command kvbench measures the throughput and latency of a kvd cluster.
package main

import (
	"context"
	"encoding/json"
	"flag"
	"fmt"
	"os"
	"os/signal"
	"strings"
	"time"

	"github.com/VegetableDev0701/hello-go/internal/bench"
)

func main() { os.Exit(run(os.Args[1:])) }

func run(args []string) int {
	fs := flag.NewFlagSet("kvbench", flag.ContinueOnError)
	var (
		endpoints = fs.String("endpoints", "127.0.0.1:8000", "comma-separated node addresses")
		local     = fs.Int("local", 0, "start a throwaway cluster of this many nodes in-process and benchmark it")
		token     = fs.String("token", os.Getenv("KV_TOKEN"), "bearer token")
		workload  = fs.String("workload", "mixed", "one of: "+strings.Join(bench.Workloads, ", "))
		ops       = fs.Int("n", 0, "number of operations (default 1000 unless -duration is set)")
		duration  = fs.Duration("duration", 0, "run for this long instead of a fixed count")
		conc      = fs.Int("c", 8, "concurrent workers")
		valueSize = fs.Int("value-size", 128, "value size in bytes")
		keySpace  = fs.Int("keyspace", 10000, "number of distinct keys")
		readRatio = fs.Float64("read-ratio", 0.5, "fraction of reads in the mixed workload")
		watchers  = fs.Int("watchers", 4, "watchers in the watch workload")
		serial    = fs.Bool("serializable", false, "let followers serve reads (may be stale)")
		asJSON    = fs.Bool("json", false, "print the result as JSON")
	)
	if err := fs.Parse(args); err != nil {
		return 2
	}
	cfg := bench.Config{
		Endpoints: strings.Split(*endpoints, ","), Token: *token, Workload: *workload,
		Ops: *ops, Duration: *duration, Concurrency: *conc, ValueSize: *valueSize,
		KeySpace: *keySpace, ReadRatio: *readRatio, Watchers: *watchers, Serializable: *serial,
	}
	if *local > 0 {
		l, err := bench.StartLocal(*local)
		if err != nil {
			fmt.Fprintf(os.Stderr, "kvbench: %v\n", err)
			return 1
		}
		defer l.Stop()
		cfg.Endpoints = l.Endpoints
		fmt.Fprintf(os.Stderr, "kvbench: local %d-node cluster at %s\n", *local, strings.Join(l.Endpoints, ","))
	}
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt)
	defer stop()
	start := time.Now()
	res, err := bench.Run(ctx, cfg)
	if err != nil {
		fmt.Fprintf(os.Stderr, "kvbench: %v\n", err)
		return 1
	}
	if *asJSON {
		enc := json.NewEncoder(os.Stdout)
		enc.SetIndent("", "  ")
		_ = enc.Encode(map[string]any{
			"workload": res.Workload, "ops": res.Ops, "errors": res.Errors, "elapsed_ms": res.Elapsed.Milliseconds(),
			"ops_per_sec": res.OpsPerSec, "latency_us": map[string]int64{
				"mean": res.Latency.Mean.Microseconds(), "p50": res.Latency.P50.Microseconds(),
				"p90": res.Latency.P90.Microseconds(), "p99": res.Latency.P99.Microseconds(),
				"p999": res.Latency.P999.Microseconds(), "max": res.Latency.Max.Microseconds(),
			},
			"notes": res.Notes,
		})
	} else {
		fmt.Println(res)
		fmt.Fprintf(os.Stderr, "(total wall time %v)\n", time.Since(start).Round(time.Millisecond))
	}
	if res.Errors > 0 {
		return 1
	}
	return 0
}
