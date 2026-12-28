package main

import (
	"bytes"
	"context"
	"testing"
	"time"

	"github.com/VegetableDev0701/hello-go/internal/testcluster"
)

func TestEveryJobIsDoneExactlyOnce(t *testing.T) {
	c := testcluster.New(t, testcluster.Options{})
	ctx, cancel := context.WithTimeout(context.Background(), 90*time.Second)
	defer cancel()
	var out bytes.Buffer
	res, err := run(ctx, c.Endpoints(), 24, 4, 0, &out)
	if err != nil {
		t.Fatalf("%v\n%s", err, out.String())
	}
	if res.Done != 24 || len(res.ProcessedBy) != 24 {
		t.Fatalf("done %d, distinct %d", res.Done, len(res.ProcessedBy))
	}
	if res.Claims != 24 {
		t.Fatalf("%d claims for 24 jobs: with no crashes every job should be claimed once", res.Claims)
	}
	for id, n := range res.ProcessedBy {
		if n != 1 {
			t.Fatalf("job %s was completed %d times", id, n)
		}
	}
}

func TestJobsAbandonedByCrashedWorkersAreRecovered(t *testing.T) {
	c := testcluster.New(t, testcluster.Options{})
	ctx, cancel := context.WithTimeout(context.Background(), 90*time.Second)
	defer cancel()
	var out bytes.Buffer
	res, err := run(ctx, c.Endpoints(), 12, 3, 3, &out) // three claims are abandoned
	if err != nil {
		t.Fatalf("%v\n%s", err, out.String())
	}
	if res.Done != 12 {
		t.Fatalf("only %d of 12 jobs finished", res.Done)
	}
	// 12 jobs plus 3 abandoned claims: the abandoned jobs were claimed again once
	// their leases expired, and then finished.
	if res.Claims != 12+3 {
		t.Fatalf("%d claims, want 15 (12 jobs + 3 abandoned claims)", res.Claims)
	}
	for id, n := range res.ProcessedBy {
		if n != 1 {
			t.Fatalf("job %s was completed %d times", id, n)
		}
	}
}
