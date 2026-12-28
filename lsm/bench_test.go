package lsm

import (
	"fmt"
	"math/rand"
	"testing"
)

func benchDB(b *testing.B, opts Options) *DB {
	b.Helper()
	db, err := Open(b.TempDir(), opts)
	if err != nil {
		b.Fatal(err)
	}
	b.Cleanup(func() { db.Close() })
	return db
}

func BenchmarkPut(b *testing.B) {
	db := benchDB(b, Options{})
	val := make([]byte, 100)
	b.SetBytes(int64(len(val)) + 14)
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		if err := db.Put([]byte(fmt.Sprintf("key-%010d", i)), val); err != nil {
			b.Fatal(err)
		}
	}
}

func BenchmarkBatchPut100(b *testing.B) {
	db := benchDB(b, Options{})
	val := make([]byte, 100)
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		var batch Batch
		for j := 0; j < 100; j++ {
			batch.Put([]byte(fmt.Sprintf("key-%010d", i*100+j)), val)
		}
		if err := db.Write(&batch); err != nil {
			b.Fatal(err)
		}
	}
}

func fillAndFlush(b *testing.B, db *DB, n int) {
	b.Helper()
	for i := 0; i < n; i++ {
		if err := db.Put([]byte(fmt.Sprintf("key-%010d", i)), []byte(fmt.Sprintf(`{"id":%d,"state":"active"}`, i))); err != nil {
			b.Fatal(err)
		}
	}
	if err := db.CompactAll(); err != nil {
		b.Fatal(err)
	}
}

func BenchmarkGetFromTables(b *testing.B) {
	db := benchDB(b, Options{})
	const n = 100000
	fillAndFlush(b, db, n)
	rnd := rand.New(rand.NewSource(1))
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		if _, err := db.Get([]byte(fmt.Sprintf("key-%010d", rnd.Intn(n)))); err != nil {
			b.Fatal(err)
		}
	}
}

func BenchmarkGetFromTablesNoCache(b *testing.B) {
	db := benchDB(b, Options{BlockCacheBytes: -1})
	const n = 100000
	fillAndFlush(b, db, n)
	rnd := rand.New(rand.NewSource(1))
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		if _, err := db.Get([]byte(fmt.Sprintf("key-%010d", rnd.Intn(n)))); err != nil {
			b.Fatal(err)
		}
	}
}

func BenchmarkGetFromMemtable(b *testing.B) {
	db := benchDB(b, Options{MemtableSize: 256 << 20})
	for i := 0; i < 50000; i++ {
		_ = db.Put([]byte(fmt.Sprintf("key-%010d", i)), []byte("v"))
	}
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		if _, err := db.Get([]byte(fmt.Sprintf("key-%010d", i%50000))); err != nil {
			b.Fatal(err)
		}
	}
}

func BenchmarkScan1000(b *testing.B) {
	db := benchDB(b, Options{})
	fillAndFlush(b, db, 50000)
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		es, err := db.Scan([]byte("key-0000010000"), nil, 1000)
		if err != nil || len(es) != 1000 {
			b.Fatalf("%d %v", len(es), err)
		}
	}
}
