package store

import (
	"fmt"
	"testing"
)

func benchStore(b *testing.B) *Store {
	b.Helper()
	s, err := Open(b.TempDir(), Options{})
	if err != nil {
		b.Fatal(err)
	}
	b.Cleanup(func() { s.Close() })
	return s
}

func BenchmarkApplyPut(b *testing.B) {
	s := benchStore(b)
	val := make([]byte, 100)
	cmds := make([][]byte, 1024)
	for i := range cmds {
		cmds[i] = Put([]byte(fmt.Sprintf("key-%06d", i)), val, 0).Encode()
	}
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		s.Apply(uint64(i+1), cmds[i%len(cmds)])
	}
}

func BenchmarkApplyCAS(b *testing.B) {
	s := benchStore(b)
	s.Apply(1, Put([]byte("k"), []byte("0"), 0).Encode())
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		c := CompareAndSwap([]byte("k"), []byte("0"), []byte("0"), true)
		s.Apply(uint64(i+2), c.Encode())
	}
}

func BenchmarkApplyTxn10Puts(b *testing.B) {
	s := benchStore(b)
	c := &Command{Kind: CmdTxn}
	for i := 0; i < 10; i++ {
		c.Then = append(c.Then, Mutation{Kind: MutPut, Key: []byte(fmt.Sprintf("k%d", i)), Value: make([]byte, 100)})
	}
	enc := c.Encode()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		s.Apply(uint64(i+1), enc)
	}
}

func BenchmarkGet(b *testing.B) {
	s := benchStore(b)
	for i := 0; i < 10000; i++ {
		s.Apply(uint64(i+1), Put([]byte(fmt.Sprintf("key-%06d", i)), []byte("value"), 0).Encode())
	}
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		if _, ok, err := s.Get([]byte(fmt.Sprintf("key-%06d", i%10000))); err != nil || !ok {
			b.Fatal("missing", err)
		}
	}
}

func BenchmarkEncodeDecodeCommand(b *testing.B) {
	enc := sampleCommand().Encode()
	b.SetBytes(int64(len(enc)))
	for i := 0; i < b.N; i++ {
		if _, err := DecodeCommand(enc); err != nil {
			b.Fatal(err)
		}
	}
}
