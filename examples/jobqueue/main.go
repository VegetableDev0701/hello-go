// Command jobqueue is a work queue built from three primitives: jobs are keys,
// a worker claims a job with an atomic "job exists and has no lease" transaction
// that creates a lease key with a TTL, and finishing a job deletes both. If a worker dies, its lease expires and another
// worker picks the job up, so every job is completed even when workers fail.
package main

import (
	"context"
	"flag"
	"fmt"
	"io"
	"os"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/VegetableDev0701/hello-go/client"
)

const (
	jobPrefix   = "examples/jobs/"
	leasePrefix = "examples/leases/"
)

func main() {
	endpoints := flag.String("endpoints", "127.0.0.1:8000", "comma-separated node addresses")
	jobs := flag.Int("jobs", 20, "jobs to enqueue")
	workers := flag.Int("workers", 4, "workers")
	flag.Parse()
	ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
	defer cancel()
	res, err := run(ctx, strings.Split(*endpoints, ","), *jobs, *workers, 0, os.Stdout)
	if err != nil {
		fmt.Fprintln(os.Stderr, "jobqueue:", err)
		os.Exit(1)
	}
	fmt.Fprintf(os.Stdout, "%d jobs done with %d claims (%d were redone after a worker crashed)\n", res.Done, res.Claims, res.Claims-res.Done)
}

// Result summarises a run.
type Result struct {
	Done int
	// Claims counts every successful claim. It exceeds Done by exactly the
	// number of claims abandoned by crashed workers, which were later redone.
	Claims int
	// ProcessedBy counts completions per job id (every value must be 1).
	ProcessedBy map[string]int
}

// run enqueues jobs and processes them with workers. crashes workers abandon
// their first job without finishing it, to exercise lease expiry.
func run(ctx context.Context, endpoints []string, jobs, workers, crashes int, out io.Writer) (*Result, error) {
	cl, err := client.New(client.Config{Endpoints: endpoints})
	if err != nil {
		return nil, err
	}
	for i := 0; i < jobs; i++ {
		if _, err := cl.Put(ctx, []byte(fmt.Sprintf("%s%04d", jobPrefix, i)), []byte(fmt.Sprintf("payload-%d", i))); err != nil {
			return nil, err
		}
	}

	var (
		mu        sync.Mutex
		processed = map[string]int{}
		claims    atomic.Int64
		crashLeft atomic.Int64
		wg        sync.WaitGroup
		firstErr  atomic.Pointer[error]
	)
	crashLeft.Store(int64(crashes))
	for w := 0; w < workers; w++ {
		wg.Add(1)
		go func(w int) {
			defer wg.Done()
			me := []byte(fmt.Sprintf("worker-%d", w))
			for ctx.Err() == nil {
				res, err := cl.GetPrefix(ctx, []byte(jobPrefix))
				if err != nil {
					firstErr.CompareAndSwap(nil, &err)
					return
				}
				if len(res.KVs) == 0 {
					return // the queue is drained
				}
				claimedAny := false
				for _, job := range res.KVs {
					id := string(job.Key[len(jobPrefix):])
					lease := []byte(leasePrefix + id)
					// Claim atomically: take the lease only if the job still exists
					// (another worker may have finished it since we listed the
					// queue) and nobody else holds a lease on it.
					claim, err := cl.Txn().
						If(client.Present(job.Key), client.Absent(lease)).
						Then(client.OpPut(lease, me).WithTTL(600 * time.Millisecond)).
						Commit(ctx)
					if err != nil {
						firstErr.CompareAndSwap(nil, &err)
						return
					}
					if !claim.Succeeded {
						continue
					}
					claimedAny = true
					claims.Add(1)
					if crashLeft.Add(-1) >= 0 {
						fmt.Fprintf(out, "%s claimed job %s and crashed\n", me, id)
						break // abandon the job: its lease will expire
					}
					time.Sleep(10 * time.Millisecond) // the work
					// Finish: delete the job and the lease together, and only if
					// the job is still there (another worker may have raced us).
					txn, err := cl.Txn().
						If(client.Present(job.Key)).
						Then(client.OpDelete(job.Key), client.OpDelete(lease)).
						Commit(ctx)
					if err != nil {
						firstErr.CompareAndSwap(nil, &err)
						return
					}
					if txn.Succeeded {
						mu.Lock()
						processed[id]++
						mu.Unlock()
						fmt.Fprintf(out, "%s finished job %s\n", me, id)
					}
					break
				}
				if !claimedAny {
					time.Sleep(50 * time.Millisecond) // every job is leased: wait for results or expiry
				}
			}
		}(w)
	}
	wg.Wait()
	if e := firstErr.Load(); e != nil {
		return nil, *e
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	res := &Result{ProcessedBy: processed, Claims: int(claims.Load())}
	for _, n := range processed {
		res.Done += n
	}
	if res.Done != jobs {
		return res, fmt.Errorf("%d of %d jobs were completed", res.Done, jobs)
	}
	return res, nil
}
