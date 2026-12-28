package lsm

import (
	"fmt"
	"math/rand"
	"sort"
	"testing"
)

// checkAgainstModel compares point reads and a full scan with the reference map.
func checkAgainstModel(t *testing.T, db *DB, model map[string]string, keyspace int, step int) {
	t.Helper()
	for i := 0; i < keyspace; i++ {
		k := keyN(i)
		want, ok := model[k]
		got, err := db.Get([]byte(k))
		switch {
		case ok && (err != nil || string(got) != want):
			t.Fatalf("step %d: Get(%s) = %q, %v; want %q", step, k, got, err, want)
		case !ok && err != ErrNotFound:
			t.Fatalf("step %d: Get(%s) = %q, %v; want ErrNotFound", step, k, got, err)
		}
	}
	entries, err := db.Scan(nil, nil, 0)
	if err != nil {
		t.Fatalf("step %d: scan: %v", step, err)
	}
	var keys []string
	for k := range model {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	if len(entries) != len(keys) {
		t.Fatalf("step %d: scan returned %d entries, model has %d", step, len(entries), len(keys))
	}
	for i, e := range entries {
		if string(e.Key) != keys[i] || string(e.Value) != model[keys[i]] {
			t.Fatalf("step %d: scan entry %d = %s/%s, want %s/%s", step, i, e.Key, e.Value, keys[i], model[keys[i]])
		}
	}
}

func runModel(t *testing.T, seed int64, steps, keyspace int, opts Options) {
	rnd := rand.New(rand.NewSource(seed))
	dir := t.TempDir()
	db := openDB(t, dir, opts)
	model := map[string]string{}
	defer func() { db.Close() }()

	for step := 0; step < steps; step++ {
		switch r := rnd.Intn(100); {
		case r < 55:
			k := keyN(rnd.Intn(keyspace))
			v := fmt.Sprintf("v%d-%d-%s", seed, step, string(make([]byte, rnd.Intn(80))))
			if err := db.Put([]byte(k), []byte(v)); err != nil {
				t.Fatal(err)
			}
			model[k] = v
		case r < 75:
			k := keyN(rnd.Intn(keyspace))
			if err := db.Delete([]byte(k)); err != nil {
				t.Fatal(err)
			}
			delete(model, k)
		case r < 85:
			var b Batch
			for j := 0; j < 1+rnd.Intn(6); j++ {
				k := keyN(rnd.Intn(keyspace))
				if rnd.Intn(3) == 0 {
					b.Delete([]byte(k))
					delete(model, k)
				} else {
					v := fmt.Sprintf("b%d-%d-%d", seed, step, j)
					b.Put([]byte(k), []byte(v))
					model[k] = v
				}
			}
			if err := db.Write(&b); err != nil {
				t.Fatal(err)
			}
		case r < 90:
			if err := db.Flush(); err != nil {
				t.Fatal(err)
			}
		case r < 92:
			if err := db.CompactAll(); err != nil {
				t.Fatal(err)
			}
		case r < 95:
			if err := db.Close(); err != nil {
				t.Fatal(err)
			}
			db = openDB(t, dir, opts)
		default:
			k := keyN(rnd.Intn(keyspace))
			want, ok := model[k]
			got, err := db.Get([]byte(k))
			if ok != (err == nil) || (ok && string(got) != want) {
				t.Fatalf("step %d: Get(%s) = %q, %v; model %q ok=%v", step, k, got, err, want, ok)
			}
		}
		if step%250 == 249 {
			checkAgainstModel(t, db, model, keyspace, step)
		}
	}
	checkAgainstModel(t, db, model, keyspace, steps)
}

func TestRandomOpsAgainstModel(t *testing.T) {
	for seed := int64(1); seed <= 4; seed++ {
		seed := seed
		t.Run(fmt.Sprintf("seed%d", seed), func(t *testing.T) {
			runModel(t, seed, 3000, 150, smallOpts())
		})
	}
}

func TestRandomOpsNoAutoCompaction(t *testing.T) {
	opts := smallOpts()
	opts.DisableAutoCompaction = true
	runModel(t, 99, 2500, 120, opts)
}

func TestRandomOpsTinyMemtable(t *testing.T) {
	opts := smallOpts()
	opts.MemtableSize = 512
	opts.TargetFileSize = 1 << 10
	opts.BaseLevelBytes = 4 << 10
	runModel(t, 7, 2000, 100, opts)
}
