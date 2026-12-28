package histogram

import (
	"math"
	"math/rand"
	"sort"
	"testing"
	"time"
)

func TestIndexAndBoundsAreConsistent(t *testing.T) {
	// Every value lies inside its bucket's [lower, upper] range, and buckets
	// are contiguous and ordered.
	for _, v := range []int64{0, 1, 31, 32, 33, 63, 64, 1000, 4095, 4096, 1e6, 1e9, 1e12, 1 << 40, 1 << 42} {
		i := index(v)
		if lo, hi := lowerBound(i), upperBound(i); v < lo || v > hi {
			t.Errorf("value %d is outside bucket %d [%d, %d]", v, i, lo, hi)
		}
	}
	for i := 0; i < nBuckets-1; i++ {
		if upperBound(i)+1 != lowerBound(i+1) {
			t.Fatalf("gap between buckets %d and %d: %d vs %d", i, i+1, upperBound(i), lowerBound(i+1))
		}
	}
	if index(math.MaxInt64) != nBuckets-1 {
		t.Fatal("the largest value should land in the overflow bucket")
	}
}

func TestBucketWidthIsBoundedRelativeToValue(t *testing.T) {
	for _, v := range []int64{100, 1000, 12345, 1e6, 987654321, 1 << 38} {
		i := index(v)
		width := float64(upperBound(i) - lowerBound(i) + 1)
		if rel := width / float64(lowerBound(i)); rel > 1.0/16 {
			t.Errorf("bucket for %d has relative width %.3f", v, rel)
		}
	}
}

func TestEmptyHistogram(t *testing.T) {
	h := New()
	if h.Count() != 0 || h.Mean() != 0 || h.Min() != 0 || h.Max() != 0 || h.Quantile(0.5) != 0 {
		t.Fatal("an empty histogram should report zeros")
	}
	if s := h.Summarize(); s.Count != 0 || s.P99 != 0 {
		t.Fatalf("summary %+v", s)
	}
}

func TestBasicStatistics(t *testing.T) {
	h := New()
	for _, ms := range []int{1, 2, 3, 4, 5} {
		h.Record(time.Duration(ms) * time.Millisecond)
	}
	if h.Count() != 5 || h.Min() != time.Millisecond || h.Max() != 5*time.Millisecond {
		t.Fatalf("count=%d min=%v max=%v", h.Count(), h.Min(), h.Max())
	}
	if h.Mean() != 3*time.Millisecond {
		t.Fatalf("mean = %v", h.Mean())
	}
	if h.Quantile(0) != h.Min() || h.Quantile(1) != h.Max() || h.Quantile(-1) != h.Min() || h.Quantile(2) != h.Max() {
		t.Fatal("quantile clamping wrong")
	}
}

func TestNegativeDurationsCountAsZero(t *testing.T) {
	h := New()
	h.Record(-5 * time.Second)
	if h.Count() != 1 || h.Max() != 0 || h.Min() != 0 {
		t.Fatalf("count=%d min=%v max=%v", h.Count(), h.Min(), h.Max())
	}
}

func TestQuantilesTrackTheTrueDistribution(t *testing.T) {
	rnd := rand.New(rand.NewSource(1))
	h := New()
	var vals []float64
	for i := 0; i < 200000; i++ {
		// A long-tailed distribution like real latencies.
		d := time.Duration(math.Exp(rnd.NormFloat64()*1.2+13)) * time.Nanosecond
		h.Record(d)
		vals = append(vals, float64(d))
	}
	sort.Float64s(vals)
	for _, q := range []float64{0.5, 0.9, 0.99, 0.999} {
		want := vals[int(q*float64(len(vals)))-1]
		got := float64(h.Quantile(q))
		if rel := math.Abs(got-want) / want; rel > 0.05 {
			t.Errorf("p%g = %.0f, true value %.0f (%.1f%% off)", q*100, got, want, rel*100)
		}
	}
}

func TestQuantileNeverExceedsTheObservedRange(t *testing.T) {
	h := New()
	h.Record(1000 * time.Nanosecond)
	h.Record(1001 * time.Nanosecond)
	for _, q := range []float64{0.01, 0.5, 0.99, 0.999} {
		if v := h.Quantile(q); v < h.Min() || v > h.Max() {
			t.Errorf("q=%g gave %v outside [%v, %v]", q, v, h.Min(), h.Max())
		}
	}
}

func TestMerge(t *testing.T) {
	a, b, all := New(), New(), New()
	rnd := rand.New(rand.NewSource(2))
	for i := 0; i < 5000; i++ {
		d := time.Duration(rnd.Intn(1_000_000)) * time.Nanosecond
		all.Record(d)
		if i%2 == 0 {
			a.Record(d)
		} else {
			b.Record(d)
		}
	}
	a.Merge(b)
	a.Merge(New()) // merging an empty histogram changes nothing
	if a.Count() != all.Count() || a.Min() != all.Min() || a.Max() != all.Max() || a.Mean() != all.Mean() {
		t.Fatalf("merged %v vs %v", a.Summarize(), all.Summarize())
	}
	for _, q := range []float64{0.5, 0.99} {
		if a.Quantile(q) != all.Quantile(q) {
			t.Errorf("p%g differs after merge", q*100)
		}
	}
}

func TestHugeValuesDoNotOverflow(t *testing.T) {
	h := New()
	h.Record(time.Duration(math.MaxInt64))
	h.Record(48 * time.Hour)
	if h.Count() != 2 || h.Max() != time.Duration(math.MaxInt64) {
		t.Fatalf("count=%d max=%v", h.Count(), h.Max())
	}
	_ = h.Quantile(0.5)
}

func TestSummaryString(t *testing.T) {
	h := New()
	h.Record(1500 * time.Microsecond)
	if s := h.Summarize().String(); len(s) == 0 {
		t.Fatal("empty summary string")
	}
}

func BenchmarkRecord(b *testing.B) {
	h := New()
	for i := 0; i < b.N; i++ {
		h.Record(time.Duration(i%100000) * time.Nanosecond)
	}
}
