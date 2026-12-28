package client

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"net/http"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/VegetableDev0701/hello-go/internal/testcluster"
	"github.com/VegetableDev0701/hello-go/server"
	"github.com/VegetableDev0701/hello-go/store"
)

func ctxT(t *testing.T) context.Context {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	t.Cleanup(cancel)
	return ctx
}

func TestPutGetDelete(t *testing.T) {
	cl := newClient(t, testcluster.New(t, testcluster.Options{}), nil)
	ctx := ctxT(t)
	res, err := cl.Put(ctx, []byte("name"), []byte("ada"))
	if err != nil || res.Revision == 0 || res.HadPrev {
		t.Fatalf("put: %+v %v", res, err)
	}
	kv, err := cl.Get(ctx, []byte("name"))
	if err != nil || string(kv.Value) != "ada" || kv.ModRevision != res.Revision {
		t.Fatalf("get: %+v %v", kv, err)
	}
	res, _ = cl.Put(ctx, []byte("name"), []byte("grace"))
	if !res.HadPrev || string(res.PrevValue) != "ada" {
		t.Fatalf("overwrite: %+v", res)
	}
	existed, err := cl.Delete(ctx, []byte("name"))
	if err != nil || !existed {
		t.Fatalf("delete: %v %v", existed, err)
	}
	if _, err := cl.Get(ctx, []byte("name")); !errors.Is(err, ErrNotFound) {
		t.Fatalf("get after delete: %v", err)
	}
	if existed, _ := cl.Delete(ctx, []byte("name")); existed {
		t.Fatal("deleting a missing key reported success")
	}
}

func TestAwkwardKeys(t *testing.T) {
	cl := newClient(t, testcluster.New(t, testcluster.Options{}), nil)
	ctx := ctxT(t)
	keys := [][]byte{
		[]byte("with space"), []byte("a/b/c"), []byte("question?mark"), []byte("100%"), []byte("hash#tag"),
		[]byte("/leading-slash"), {0x00, 0xff, 0x7f}, []byte("ünïcode"),
	}
	for i, k := range keys {
		v := []byte(fmt.Sprint("v", i))
		if _, err := cl.Put(ctx, k, v); err != nil {
			t.Fatalf("put %q: %v", k, err)
		}
		kv, err := cl.Get(ctx, k)
		if err != nil || !bytes.Equal(kv.Value, v) {
			t.Fatalf("get %q: %+v %v", k, kv, err)
		}
	}
	for _, k := range keys {
		if existed, err := cl.Delete(ctx, k); err != nil || !existed {
			t.Fatalf("delete %q: %v %v", k, existed, err)
		}
	}
}

func TestPutConditions(t *testing.T) {
	cl := newClient(t, testcluster.New(t, testcluster.Options{}), nil)
	ctx := ctxT(t)
	if _, err := cl.Put(ctx, []byte("k"), []byte("1"), IfAbsent()); err != nil {
		t.Fatal(err)
	}
	if _, err := cl.Put(ctx, []byte("k"), []byte("2"), IfAbsent()); !errors.Is(err, ErrPreconditionFailed) {
		t.Fatalf("second IfAbsent: %v", err)
	}
	kv, _ := cl.Get(ctx, []byte("k"))
	if _, err := cl.Put(ctx, []byte("k"), []byte("3"), IfModRevision(kv.ModRevision+100)); !errors.Is(err, ErrPreconditionFailed) {
		t.Fatalf("wrong revision: %v", err)
	}
	if _, err := cl.Put(ctx, []byte("k"), []byte("3"), IfModRevision(kv.ModRevision)); err != nil {
		t.Fatalf("right revision: %v", err)
	}
	// Binary keys take the transaction path but keep the same semantics.
	bin := []byte{0, 1, 2}
	if _, err := cl.Put(ctx, bin, []byte("x"), IfAbsent()); err != nil {
		t.Fatal(err)
	}
	if _, err := cl.Put(ctx, bin, []byte("y"), IfAbsent()); !errors.Is(err, ErrPreconditionFailed) {
		t.Fatalf("binary IfAbsent: %v", err)
	}
}

func TestTTL(t *testing.T) {
	cl := newClient(t, testcluster.New(t, testcluster.Options{}), nil)
	ctx := ctxT(t)
	if _, err := cl.Put(ctx, []byte("lease"), []byte("v"), WithTTL(150*time.Millisecond)); err != nil {
		t.Fatal(err)
	}
	kv, err := cl.Get(ctx, []byte("lease"))
	if err != nil || kv.ExpiresAt.IsZero() {
		t.Fatalf("fresh lease: %+v %v", kv, err)
	}
	waitFor(t, "expiry", func() bool {
		_, err := cl.Get(ctx, []byte("lease"))
		return errors.Is(err, ErrNotFound)
	})
}

func TestRanges(t *testing.T) {
	cl := newClient(t, testcluster.New(t, testcluster.Options{}), nil)
	ctx := ctxT(t)
	for i := 0; i < 30; i++ {
		cl.Put(ctx, []byte(fmt.Sprintf("item/%03d", i)), []byte("v"))
	}
	cl.Put(ctx, []byte("zzz"), []byte("v"))
	res, err := cl.GetPrefix(ctx, []byte("item/"))
	if err != nil || len(res.KVs) != 30 || res.More {
		t.Fatalf("prefix: %d more=%v err=%v", len(res.KVs), res.More, err)
	}
	res, _ = cl.GetPrefix(ctx, []byte("item/"), Limit(10), KeysOnly())
	if len(res.KVs) != 10 || !res.More || res.KVs[0].Value != nil {
		t.Fatalf("limited: %d more=%v", len(res.KVs), res.More)
	}
	res, _ = cl.GetRange(ctx, []byte("item/005"), []byte("item/010"))
	if len(res.KVs) != 5 || string(res.KVs[0].Key) != "item/005" {
		t.Fatalf("range: %d", len(res.KVs))
	}
	res, _ = cl.GetRange(ctx, []byte("item/025"), nil)
	if len(res.KVs) != 6 { // 025..029 and zzz
		t.Fatalf("open range: %d", len(res.KVs))
	}
}

func TestDeletePrefixAndRange(t *testing.T) {
	cl := newClient(t, testcluster.New(t, testcluster.Options{}), nil)
	ctx := ctxT(t)
	for i := 0; i < 20; i++ {
		cl.Put(ctx, []byte(fmt.Sprintf("tmp/%02d", i)), []byte("v"))
	}
	cl.Put(ctx, []byte("keep"), []byte("v"))
	n, err := cl.DeleteRange(ctx, []byte("tmp/05"), []byte("tmp/10"))
	if err != nil || n != 5 {
		t.Fatalf("range delete: %d %v", n, err)
	}
	n, err = cl.DeletePrefix(ctx, []byte("tmp/"))
	if err != nil || n != 15 {
		t.Fatalf("prefix delete: %d %v", n, err)
	}
	if _, err := cl.Get(ctx, []byte("keep")); err != nil {
		t.Fatal("unrelated key deleted")
	}
}

func TestTransactions(t *testing.T) {
	cl := newClient(t, testcluster.New(t, testcluster.Options{}), nil)
	ctx := ctxT(t)
	cl.Put(ctx, []byte("a"), []byte("100"))
	cl.Put(ctx, []byte("b"), []byte("0"))
	res, err := cl.Txn().
		If(ValueEquals([]byte("a"), []byte("100")), Present([]byte("b"))).
		Then(OpPut([]byte("a"), []byte("60")).WithPrev(), OpPut([]byte("b"), []byte("40"))).
		Else(OpPut([]byte("failed"), []byte("1"))).
		Commit(ctx)
	if err != nil || !res.Succeeded || len(res.Results) != 2 || string(res.Results[0].PrevValue) != "100" {
		t.Fatalf("txn: %+v %v", res, err)
	}
	res, _ = cl.Txn().If(ValueEquals([]byte("a"), []byte("100"))).Then(OpDelete([]byte("a"))).Else(OpPut([]byte("failed"), []byte("1"))).Commit(ctx)
	if res.Succeeded {
		t.Fatal("stale condition passed")
	}
	if _, err := cl.Get(ctx, []byte("failed")); err != nil {
		t.Fatal("else branch did not run")
	}
	// Revision comparisons.
	kv, _ := cl.Get(ctx, []byte("a"))
	res, _ = cl.Txn().If(ModRevision([]byte("a")).Equal(kv.ModRevision), CreateRevision([]byte("a")).Less(kv.ModRevision+1), ModRevision([]byte("nope")).Equal(0)).
		Then(OpPut([]byte("a"), []byte("final"))).Commit(ctx)
	if !res.Succeeded {
		t.Fatal("revision comparisons failed")
	}
	res, _ = cl.Txn().If(ModRevision([]byte("a")).Greater(1 << 40)).Then(OpDelete([]byte("a"))).Commit(ctx)
	if res.Succeeded {
		t.Fatal("Greater passed for a huge revision")
	}
}

func TestCounterIsLinearizableUnderContention(t *testing.T) {
	c := testcluster.New(t, testcluster.Options{})
	cl := newClient(t, c, nil)
	ctx := ctxT(t)
	key := []byte("counter")
	cl.Put(ctx, key, []byte("0"))
	const workers, perWorker = 8, 15
	var wg sync.WaitGroup
	var retries atomic.Int64
	for w := 0; w < workers; w++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for i := 0; i < perWorker; i++ {
				for {
					kv, err := cl.Get(ctx, key)
					if err != nil {
						t.Error(err)
						return
					}
					var n int
					fmt.Sscan(string(kv.Value), &n)
					_, err = cl.Put(ctx, key, []byte(fmt.Sprint(n+1)), IfModRevision(kv.ModRevision))
					if err == nil {
						break
					}
					if !errors.Is(err, ErrPreconditionFailed) {
						t.Error(err)
						return
					}
					retries.Add(1)
				}
			}
		}()
	}
	wg.Wait()
	kv, _ := cl.Get(ctx, key)
	if string(kv.Value) != fmt.Sprint(workers*perWorker) {
		t.Fatalf("counter = %s after %d increments (%d CAS retries)", kv.Value, workers*perWorker, retries.Load())
	}
}

func TestTransfersConserveTheTotal(t *testing.T) {
	c := testcluster.New(t, testcluster.Options{})
	cl := newClient(t, c, nil)
	ctx := ctxT(t)
	const accounts, start = 5, 1000
	for i := 0; i < accounts; i++ {
		cl.Put(ctx, []byte(fmt.Sprint("acct/", i)), []byte(fmt.Sprint(start)))
	}
	var wg sync.WaitGroup
	for w := 0; w < 6; w++ {
		wg.Add(1)
		go func(w int) {
			defer wg.Done()
			for i := 0; i < 12; i++ {
				from, to := (w+i)%accounts, (w+i+1+w%3)%accounts
				if from == to {
					continue
				}
				for attempt := 0; attempt < 50; attempt++ {
					fk, tk := []byte(fmt.Sprint("acct/", from)), []byte(fmt.Sprint("acct/", to))
					fkv, err1 := cl.Get(ctx, fk)
					tkv, err2 := cl.Get(ctx, tk)
					if err1 != nil || err2 != nil {
						t.Error(err1, err2)
						return
					}
					var fb, tb int
					fmt.Sscan(string(fkv.Value), &fb)
					fmt.Sscan(string(tkv.Value), &tb)
					res, err := cl.Txn().
						If(ModRevision(fk).Equal(fkv.ModRevision), ModRevision(tk).Equal(tkv.ModRevision)).
						Then(OpPut(fk, []byte(fmt.Sprint(fb-7))), OpPut(tk, []byte(fmt.Sprint(tb+7)))).Commit(ctx)
					if err != nil {
						t.Error(err)
						return
					}
					if res.Succeeded {
						break
					}
				}
			}
		}(w)
	}
	wg.Wait()
	total := 0
	for i := 0; i < accounts; i++ {
		kv, _ := cl.Get(ctx, []byte(fmt.Sprint("acct/", i)))
		var n int
		fmt.Sscan(string(kv.Value), &n)
		total += n
	}
	if total != accounts*start {
		t.Fatalf("total = %d, want %d: a transfer was applied partially or twice", total, accounts*start)
	}
}

func TestSurvivesLeaderFailure(t *testing.T) {
	c := testcluster.New(t, testcluster.Options{})
	cl := newClient(t, c, nil)
	ctx := ctxT(t)
	for i := 0; i < 10; i++ {
		if _, err := cl.Put(ctx, keyN(i), []byte("before")); err != nil {
			t.Fatal(err)
		}
	}
	c.Kill(c.WaitLeader().ID)
	for i := 10; i < 20; i++ {
		if _, err := cl.Put(ctx, keyN(i), []byte("after")); err != nil {
			t.Fatalf("put %d after the leader died: %v", i, err)
		}
	}
	for i := 0; i < 20; i++ {
		kv, err := cl.Get(ctx, keyN(i))
		want := "before"
		if i >= 10 {
			want = "after"
		}
		if err != nil || string(kv.Value) != want {
			t.Fatalf("key %d: %+v %v", i, kv, err)
		}
	}
}

func TestFirstEndpointDownIsSkipped(t *testing.T) {
	c := testcluster.New(t, testcluster.Options{})
	c.Kill(1)
	cl := newClient(t, c, nil) // endpoint 1 is listed first and refuses connections
	if _, err := cl.Put(ctxT(t), []byte("k"), []byte("v")); err != nil {
		t.Fatal(err)
	}
}

func TestFollowerOnlyEndpointListRedirectsToLeader(t *testing.T) {
	c := testcluster.New(t, testcluster.Options{})
	f := c.Follower()
	cl := newClient(t, c, func(cfg *Config) { cfg.Endpoints = []string{f.Addr} })
	if _, err := cl.Put(ctxT(t), []byte("k"), []byte("v")); err != nil {
		t.Fatalf("write through a follower: %v", err)
	}
	if kv, err := cl.Get(ctxT(t), []byte("k")); err != nil || string(kv.Value) != "v" {
		t.Fatalf("read through a follower: %+v %v", kv, err)
	}
}

func TestSerializableReadFromAFollower(t *testing.T) {
	c := testcluster.New(t, testcluster.Options{})
	f := c.Follower()
	writer := newClient(t, c, nil)
	reader := newClient(t, c, func(cfg *Config) { cfg.Endpoints = []string{f.Addr} })
	ctx := ctxT(t)
	writer.Put(ctx, []byte("k"), []byte("v"))
	waitFor(t, "the follower to serve the key locally", func() bool {
		kv, err := reader.Get(ctx, []byte("k"), Serializable())
		return err == nil && string(kv.Value) == "v"
	})
}

func TestNoEndpointsReachable(t *testing.T) {
	cl, _ := New(Config{Endpoints: []string{"127.0.0.1:1"}, MaxAttempts: 3, Backoff: time.Millisecond, RequestTimeout: time.Second})
	_, err := cl.Get(ctxT(t), []byte("k"))
	if !errors.Is(err, ErrNoEndpoints) {
		t.Fatalf("err = %v", err)
	}
	if _, err := New(Config{}); err == nil {
		t.Fatal("New accepted an empty endpoint list")
	}
}

func TestContextCancellation(t *testing.T) {
	cl, _ := New(Config{Endpoints: []string{"127.0.0.1:1"}, MaxAttempts: 100, Backoff: 50 * time.Millisecond, RequestTimeout: time.Second})
	ctx, cancel := context.WithTimeout(context.Background(), 150*time.Millisecond)
	defer cancel()
	start := time.Now()
	_, err := cl.Get(ctx, []byte("k"))
	if !errors.Is(err, context.DeadlineExceeded) || time.Since(start) > 2*time.Second {
		t.Fatalf("err = %v after %v", err, time.Since(start))
	}
}

// A write whose reply is lost must be retried without being applied twice.
func TestLostRepliesDoNotDuplicateWrites(t *testing.T) {
	c := testcluster.New(t, testcluster.Options{})
	ft := &flakyTransport{next: http.DefaultTransport, dropFor: func(r *http.Request) bool { return r.Method == http.MethodPut }}
	cl := newClient(t, c, func(cfg *Config) { cfg.HTTPClient = &http.Client{Transport: ft} })
	ctx := ctxT(t)

	for i := 0; i < 5; i++ {
		ft.budget.Store(1) // the first reply of each write is lost
		if _, err := cl.Put(ctx, []byte("n"), []byte(fmt.Sprint(i))); err != nil {
			t.Fatalf("put %d: %v", i, err)
		}
	}
	if got := ft.dropped.Load(); got != 5 {
		t.Fatalf("%d replies were lost, want 5: the test is not exercising retries", got)
	}

	// The leader's history shows how many times the key was really written.
	leader := c.WaitLeader().Store()
	w, err := leader.Watch(store.Single([]byte("n")), 1)
	if err != nil {
		t.Fatal(err)
	}
	wctx, cancel := context.WithTimeout(ctx, 2*time.Second)
	defer cancel()
	var writes []string
	for len(writes) < 5 {
		evs, err := w.Next(wctx, 100)
		if err != nil {
			break
		}
		for _, ev := range evs {
			writes = append(writes, string(ev.Value))
		}
	}
	if fmt.Sprint(writes) != "[0 1 2 3 4]" {
		t.Fatalf("applied writes = %v, want exactly one per Put even though every first reply was lost", writes)
	}
	short, cancelShort := context.WithTimeout(ctx, 300*time.Millisecond)
	defer cancelShort()
	if more, err := w.Next(short, 100); err == nil {
		t.Fatalf("extra write events after the five: %+v", more)
	}
}

func TestLostRepliesOnIncrementsNeverDoubleCount(t *testing.T) {
	c := testcluster.New(t, testcluster.Options{})
	ft := &flakyTransport{next: http.DefaultTransport, dropFor: func(r *http.Request) bool { return r.Method == http.MethodPost }}
	cl := newClient(t, c, func(cfg *Config) { cfg.HTTPClient = &http.Client{Transport: ft} })
	ctx := ctxT(t)
	cl.Put(ctx, []byte("log"), []byte(""))
	// Appending is not idempotent by nature: a double apply would show up as a
	// repeated entry.
	for i := 0; i < 12; i++ {
		ft.budget.Store(1) // lose the first reply of each append
		kv, _ := cl.Get(ctx, []byte("log"))
		next := string(kv.Value) + fmt.Sprintf("[%d]", i)
		res, err := cl.Txn().If(ModRevision([]byte("log")).Equal(kv.ModRevision)).Then(OpPut([]byte("log"), []byte(next))).Commit(ctx)
		if err != nil || !res.Succeeded {
			t.Fatalf("append %d: %+v %v", i, res, err)
		}
	}
	kv, _ := cl.Get(ctx, []byte("log"))
	var want strings.Builder
	for i := 0; i < 12; i++ {
		fmt.Fprintf(&want, "[%d]", i)
	}
	if string(kv.Value) != want.String() {
		t.Fatalf("log = %q\nwant  %q", kv.Value, want.String())
	}
	if ft.dropped.Load() < 12 {
		t.Fatalf("only %d replies were lost", ft.dropped.Load())
	}
}

func TestAuthenticatedClient(t *testing.T) {
	c := testcluster.New(t, testcluster.Options{Tokens: map[string]server.Role{"w": server.RoleWrite, "r": server.RoleRead}})
	anon := newClient(t, c, nil)
	if _, err := anon.Put(ctxT(t), []byte("k"), []byte("v")); err == nil {
		t.Fatal("anonymous write succeeded")
	}
	w := newClient(t, c, func(cfg *Config) { cfg.Token = "w" })
	if _, err := w.Put(ctxT(t), []byte("k"), []byte("v")); err != nil {
		t.Fatalf("authorised write: %v", err)
	}
	r := newClient(t, c, func(cfg *Config) { cfg.Token = "r" })
	if _, err := r.Get(ctxT(t), []byte("k")); err != nil {
		t.Fatalf("read with a read token: %v", err)
	}
	if _, err := r.Put(ctxT(t), []byte("k2"), []byte("v")); err == nil {
		t.Fatal("a read token wrote")
	}
}

// While an election is running, followers still name the dead leader. Chasing
// those redirects must not use up the retry budget.
func TestRedirectsToADeadLeaderDoNotExhaustRetries(t *testing.T) {
	c := testcluster.New(t, testcluster.Options{})
	old := c.WaitLeader()
	cl := newClient(t, c, func(cfg *Config) {
		cfg.MaxAttempts = 6
		cfg.Backoff = 20 * time.Millisecond
		cfg.MaxBackoff = 200 * time.Millisecond
		cfg.Endpoints = []string{c.Follower().Addr}
	})
	c.Kill(old.ID)
	if _, err := cl.Put(ctxT(t), []byte("k"), []byte("v")); err != nil {
		t.Fatalf("write during failover: %v", err)
	}
}
