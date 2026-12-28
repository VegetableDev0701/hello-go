package checksum

import "testing"

func TestSumKnownVector(t *testing.T) {
	// Standard CRC-32C check value for "123456789".
	if got := Sum([]byte("123456789")); got != 0xe3069283 {
		t.Fatalf("Sum = %#x, want 0xe3069283", got)
	}
}

func TestUpdateMatchesSum(t *testing.T) {
	data := []byte("the quick brown fox jumps over the lazy dog")
	for split := 0; split <= len(data); split++ {
		got := Update(Sum(data[:split]), data[split:])
		if got != Sum(data) {
			t.Fatalf("split %d: Update = %#x, want %#x", split, got, Sum(data))
		}
	}
}

func TestMaskRoundTrip(t *testing.T) {
	for _, v := range []uint32{0, 1, 0xdeadbeef, 0xffffffff, Sum([]byte("x"))} {
		if got := Unmask(Mask(v)); got != v {
			t.Fatalf("Unmask(Mask(%#x)) = %#x", v, got)
		}
	}
}

func TestMaskChangesValue(t *testing.T) {
	v := Sum([]byte("abc"))
	if Mask(v) == v {
		t.Fatal("Mask left the value unchanged")
	}
}
