package client

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"strings"
	"testing"

	"github.com/VegetableDev0701/hello-go/internal/testcluster"
)

func populate(t *testing.T, cl *Client, n int) {
	t.Helper()
	ctx := ctxT(t)
	for i := 0; i < n; i++ {
		if _, err := cl.Put(ctx, []byte(fmt.Sprintf("data/%05d", i)), []byte(fmt.Sprintf("value-%d", i))); err != nil {
			t.Fatal(err)
		}
	}
}

func TestDumpAndLoadMoveDataBetweenClusters(t *testing.T) {
	src := newClient(t, testcluster.New(t, testcluster.Options{}), nil)
	dst := newClient(t, testcluster.New(t, testcluster.Options{}), nil)
	populate(t, src, 1300) // more than two dump pages
	src.Put(ctxT(t), []byte{0x00, 0xff, 0x01}, []byte{0xde, 0xad})

	var buf bytes.Buffer
	n, err := src.Dump(ctxT(t), nil, &buf)
	if err != nil || n != 1301 {
		t.Fatalf("dump: %d records, %v", n, err)
	}
	if lines := strings.Count(buf.String(), "\n"); lines != 1301 {
		t.Fatalf("%d lines in the dump", lines)
	}
	loaded, err := dst.Load(ctxT(t), &buf, 250)
	if err != nil || loaded != 1301 {
		t.Fatalf("load: %d, %v", loaded, err)
	}
	for _, i := range []int{0, 1, 499, 500, 501, 1299} {
		kv, err := dst.Get(ctxT(t), []byte(fmt.Sprintf("data/%05d", i)))
		if err != nil || string(kv.Value) != fmt.Sprintf("value-%d", i) {
			t.Fatalf("key %d after load: %+v %v", i, kv, err)
		}
	}
	if kv, err := dst.Get(ctxT(t), []byte{0x00, 0xff, 0x01}); err != nil || !bytes.Equal(kv.Value, []byte{0xde, 0xad}) {
		t.Fatalf("binary key after load: %+v %v", kv, err)
	}
}

func TestDumpIsOrderedAndComplete(t *testing.T) {
	cl := newClient(t, testcluster.New(t, testcluster.Options{}), nil)
	populate(t, cl, 1100)
	var buf bytes.Buffer
	if _, err := cl.Dump(ctxT(t), nil, &buf); err != nil {
		t.Fatal(err)
	}
	dec := json.NewDecoder(&buf)
	prev := ""
	count := 0
	for dec.More() {
		var r Record
		if err := dec.Decode(&r); err != nil {
			t.Fatal(err)
		}
		if string(r.Key) <= prev {
			t.Fatalf("record %q is not after %q: a page boundary repeated or skipped a key", r.Key, prev)
		}
		prev = string(r.Key)
		count++
	}
	if count != 1100 {
		t.Fatalf("%d records", count)
	}
}

func TestDumpOfAPrefixOnly(t *testing.T) {
	cl := newClient(t, testcluster.New(t, testcluster.Options{}), nil)
	ctx := ctxT(t)
	for _, k := range []string{"a/1", "a/2", "ab", "b/1", "a\xff"} {
		cl.Put(ctx, []byte(k), []byte("v"))
	}
	var buf bytes.Buffer
	n, err := cl.Dump(ctx, []byte("a/"), &buf)
	if err != nil || n != 2 {
		t.Fatalf("prefix dump: %d %v", n, err)
	}
	if strings.Contains(buf.String(), "b/1") {
		t.Fatal("keys outside the prefix were dumped")
	}
}

func TestDumpOfAnEmptyClusterIsEmpty(t *testing.T) {
	cl := newClient(t, testcluster.New(t, testcluster.Options{}), nil)
	var buf bytes.Buffer
	if n, err := cl.Dump(ctxT(t), nil, &buf); err != nil || n != 0 || buf.Len() != 0 {
		t.Fatalf("%d records, %d bytes, %v", n, buf.Len(), err)
	}
}

func TestLoadIsIdempotent(t *testing.T) {
	cl := newClient(t, testcluster.New(t, testcluster.Options{}), nil)
	dump := `{"key":"YQ==","value":"MQ=="}` + "\n" + `{"key":"Yg==","value":"Mg=="}` + "\n"
	for i := 0; i < 2; i++ {
		if n, err := cl.Load(ctxT(t), strings.NewReader(dump), 0); err != nil || n != 2 {
			t.Fatalf("load %d: %d %v", i, n, err)
		}
	}
	res, _ := cl.GetPrefix(ctxT(t), nil)
	if len(res.KVs) != 2 {
		t.Fatalf("%d keys after loading the same dump twice", len(res.KVs))
	}
}

func TestLoadRejectsBadInput(t *testing.T) {
	cl := newClient(t, testcluster.New(t, testcluster.Options{}), nil)
	cases := map[string]string{
		"not json":   "hello\n",
		"empty key":  `{"key":"","value":"MQ=="}` + "\n",
		"bad base64": `{"key":"!!!","value":"MQ=="}` + "\n",
		"truncated":  `{"key":"YQ==","val`,
	}
	for name, in := range cases {
		if _, err := cl.Load(context.Background(), strings.NewReader(in), 0); err == nil {
			t.Errorf("%s: accepted", name)
		}
	}
	// Records before the bad line are still applied in whole batches.
	good := `{"key":"YQ==","value":"MQ=="}` + "\n" + "oops\n"
	n, err := cl.Load(ctxT(t), strings.NewReader(good), 1)
	if err == nil || n != 1 {
		t.Fatalf("partial load: %d, %v", n, err)
	}
}

func TestPrefixEnd(t *testing.T) {
	if string(prefixEnd([]byte("ab"))) != "ac" || string(prefixEnd([]byte("a\xff"))) != "b" {
		t.Fatal("prefixEnd wrong")
	}
	if prefixEnd([]byte("\xff\xff")) != nil || prefixEnd(nil) != nil {
		t.Fatal("unbounded prefix should have no end")
	}
}
