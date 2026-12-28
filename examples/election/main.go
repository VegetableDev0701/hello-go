// Command election shows leader election built on a distributed lock: every
// candidate tries to hold the lock, the holder is the leader, and when it
// stops another candidate takes over.
package main

import (
	"context"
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
	candidates := flag.Int("candidates", 3, "competing candidates")
	flag.Parse()
	ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
	defer cancel()
	if _, err := run(ctx, strings.Split(*endpoints, ","), *candidates, 2, os.Stdout); err != nil {
		fmt.Fprintln(os.Stderr, "election:", err)
		os.Exit(1)
	}
}

// run starts candidates that each lead for a short term. It returns the order in
// which candidates became leader, after checking that terms never overlapped.
func run(ctx context.Context, endpoints []string, candidates, terms int, out io.Writer) ([]int, error) {
	cl, err := client.New(client.Config{Endpoints: endpoints})
	if err != nil {
		return nil, err
	}
	var (
		mu       sync.Mutex
		leader   = -1
		order    []int
		overlap  error
		wg       sync.WaitGroup
		firstErr error
	)
	for id := 0; id < candidates; id++ {
		wg.Add(1)
		go func(id int) {
			defer wg.Done()
			for term := 0; term < terms; term++ {
				m := cl.NewMutex("examples/leader", 2*time.Second)
				if err := m.Lock(ctx); err != nil {
					mu.Lock()
					if firstErr == nil {
						firstErr = err
					}
					mu.Unlock()
					return
				}
				mu.Lock()
				if leader != -1 && overlap == nil {
					overlap = fmt.Errorf("candidate %d became leader while %d still was", id, leader)
				}
				leader = id
				order = append(order, id)
				fmt.Fprintf(out, "candidate %d is the leader (fencing token %d)\n", id, m.Revision())
				mu.Unlock()

				time.Sleep(80 * time.Millisecond) // the leader's work

				mu.Lock()
				leader = -1
				mu.Unlock()
				if err := m.Unlock(ctx); err != nil {
					mu.Lock()
					if firstErr == nil {
						firstErr = err
					}
					mu.Unlock()
					return
				}
			}
		}(id)
	}
	wg.Wait()
	if firstErr != nil {
		return order, firstErr
	}
	if overlap != nil {
		return order, overlap
	}
	if len(order) != candidates*terms {
		return order, fmt.Errorf("only %d of %d terms were served", len(order), candidates*terms)
	}
	return order, nil
}
