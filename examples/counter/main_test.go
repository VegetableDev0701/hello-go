package main

import (
	"bytes"
	"context"
	"strings"
	"testing"
	"time"

	"github.com/VegetableDev0701/hello-go/internal/testcluster"
)

func TestCounterNeverLosesAnIncrement(t *testing.T) {
	c := testcluster.New(t, testcluster.Options{})
	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()
	var out bytes.Buffer
	if err := run(ctx, c.Endpoints(), 6, 10, &out); err != nil {
		t.Fatalf("%v\n%s", err, out.String())
	}
	if !strings.Contains(out.String(), "counter = 60 (expected 60)") {
		t.Fatalf("output: %s", out.String())
	}
}
