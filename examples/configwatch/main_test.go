package main

import (
	"context"
	"fmt"
	"testing"
	"time"

	"github.com/VegetableDev0701/hello-go/client"
	"github.com/VegetableDev0701/hello-go/internal/testcluster"
)

func eventually(t *testing.T, what string, cond func() bool) {
	t.Helper()
	for deadline := time.Now().Add(10 * time.Second); time.Now().Before(deadline); time.Sleep(10 * time.Millisecond) {
		if cond() {
			return
		}
	}
	t.Fatalf("timed out waiting for %s", what)
}

func TestConfigFollowsTheKeysUnderItsPrefix(t *testing.T) {
	c := testcluster.New(t, testcluster.Options{})
	cl, _ := client.New(client.Config{Endpoints: c.Endpoints(), Backoff: 10 * time.Millisecond})
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	// State that exists before the view starts must be loaded.
	cl.Put(ctx, []byte("config/db"), []byte("primary"))
	cl.Put(ctx, []byte("config/cache"), []byte("on"))
	cl.Put(ctx, []byte("unrelated"), []byte("x"))

	cfg := NewConfig(cl, "config/")
	changes := make(chan string, 16)
	cfg.OnChange = func(k, v string, deleted bool) { changes <- fmt.Sprint(k, deleted) }
	runCtx, stop := context.WithCancel(ctx)
	done := make(chan error, 1)
	go func() { done <- cfg.Run(runCtx) }()
	select {
	case <-cfg.Ready():
	case <-time.After(10 * time.Second):
		t.Fatal("the view never became ready")
	}
	if v, ok := cfg.Get("config/db"); !ok || v != "primary" {
		t.Fatalf("initial state: %q %v", v, ok)
	}
	if _, ok := cfg.Get("unrelated"); ok {
		t.Fatal("a key outside the prefix was loaded")
	}

	cl.Put(ctx, []byte("config/db"), []byte("replica"))
	cl.Put(ctx, []byte("config/new"), []byte("1"))
	cl.Delete(ctx, []byte("config/cache"))
	eventually(t, "all three changes to apply", func() bool {
		v, _ := cfg.Get("config/db")
		_, cacheLeft := cfg.Get("config/cache")
		_, hasNew := cfg.Get("config/new")
		return v == "replica" && !cacheLeft && hasNew
	})
	if got := fmt.Sprint(cfg.Snapshot()); got != "[config/db=replica config/new=1]" {
		t.Fatalf("snapshot %s", got)
	}
	stop()
	if err := <-done; err != context.Canceled {
		t.Fatalf("Run returned %v", err)
	}
}
