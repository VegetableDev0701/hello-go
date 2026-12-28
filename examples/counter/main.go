// Command counter shows optimistic concurrency: several goroutines increment
// one shared counter with compare-and-set, and no increment is ever lost.
package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"io"
	"os"
	"strings"
	"sync"
	"time"

	"github.com/VegetableDev0701/hello-go/client"
)

func main() {
	endpoints := flag.String("endpoints", "127.0.0.1:8000", "comma-separated node addresses")
	workers := flag.Int("workers", 8, "concurrent incrementers")
	each := flag.Int("each", 25, "increments per worker")
	flag.Parse()
	ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
	defer cancel()
	if err := run(ctx, strings.Split(*endpoints, ","), *workers, *each, os.Stdout); err != nil {
		fmt.Fprintln(os.Stderr, "counter:", err)
		os.Exit(1)
	}
}

// run increments the counter workers*each times and verifies the total.
func run(ctx context.Context, endpoints []string, workers, each int, out io.Writer) error {
	cl, err := client.New(client.Config{Endpoints: endpoints})
	if err != nil {
		return err
	}
	key := []byte("examples/counter")
	if _, err := cl.Put(ctx, key, []byte("0")); err != nil {
		return err
	}

	var wg sync.WaitGroup
	var mu sync.Mutex
	var conflicts int
	errs := make(chan error, workers)
	for w := 0; w < workers; w++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for i := 0; i < each; i++ {
				for {
					kv, err := cl.Get(ctx, key)
					if err != nil {
						errs <- err
						return
					}
					var n int
					fmt.Sscan(string(kv.Value), &n)
					// Succeeds only if nobody changed the counter since we read it.
					_, err = cl.Put(ctx, key, []byte(fmt.Sprint(n+1)), client.IfModRevision(kv.ModRevision))
					if err == nil {
						break
					}
					if !errors.Is(err, client.ErrPreconditionFailed) {
						errs <- err
						return
					}
					mu.Lock()
					conflicts++
					mu.Unlock()
				}
			}
		}()
	}
	wg.Wait()
	close(errs)
	if err := <-errs; err != nil {
		return err
	}

	kv, err := cl.Get(ctx, key)
	if err != nil {
		return err
	}
	want := workers * each
	fmt.Fprintf(out, "counter = %s (expected %d), %d conflicting attempts retried\n", kv.Value, want, conflicts)
	if string(kv.Value) != fmt.Sprint(want) {
		return fmt.Errorf("lost updates: counter is %s, expected %d", kv.Value, want)
	}
	return nil
}
