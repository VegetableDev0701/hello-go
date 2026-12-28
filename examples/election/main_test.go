package main

import (
	"bytes"
	"context"
	"testing"
	"time"

	"github.com/VegetableDev0701/hello-go/internal/testcluster"
)

func TestLeadersNeverOverlapAndEveryoneGetsATurn(t *testing.T) {
	c := testcluster.New(t, testcluster.Options{})
	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()
	var out bytes.Buffer
	order, err := run(ctx, c.Endpoints(), 3, 2, &out)
	if err != nil {
		t.Fatalf("%v\n%s", err, out.String())
	}
	counts := map[int]int{}
	for _, id := range order {
		counts[id]++
	}
	for id := 0; id < 3; id++ {
		if counts[id] != 2 {
			t.Fatalf("candidate %d led %d times, want 2 (order %v)", id, counts[id], order)
		}
	}
}
