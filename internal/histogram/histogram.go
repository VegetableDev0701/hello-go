// Package histogram records latencies in a log-linear histogram: values are
// grouped into power-of-two ranges and each range is split into 32 equal
// sub-buckets, giving a bounded relative error of about 3% over a very wide
// range with a small fixed memory footprint. A Histogram is not safe for
// concurrent use; give each worker its own and Merge them.
package histogram

import (
	"fmt"
	"math"
	"math/bits"
	"time"
)

const (
	subBits    = 5
	subBuckets = 1 << subBits // 32
	// maxExp is the largest power of two tracked: 2^43 ns is about 2.4 hours.
	maxExp   = 43
	nBuckets = (maxExp - subBits + 2) * subBuckets
)

// Histogram counts durations.
type Histogram struct {
	counts [nBuckets]uint64
	n      uint64
	sum    float64 // nanoseconds
	min    int64
	max    int64
}

// New returns an empty histogram.
func New() *Histogram { return &Histogram{min: math.MaxInt64} }

// index maps a nanosecond value to its bucket.
func index(v int64) int {
	if v < subBuckets {
		return int(v)
	}
	exp := bits.Len64(uint64(v)) - 1
	if exp > maxExp {
		return nBuckets - 1
	}
	shift := exp - subBits
	return (shift+1)*subBuckets + int(uint64(v)>>shift)&(subBuckets-1)
}

// lowerBound returns the smallest value that falls in bucket i.
func lowerBound(i int) int64 {
	if i < subBuckets {
		return int64(i)
	}
	shift := i/subBuckets - 1
	sub := i % subBuckets
	return (int64(subBuckets) + int64(sub)) << shift
}

// upperBound returns the largest value in bucket i.
func upperBound(i int) int64 {
	if i == nBuckets-1 {
		return math.MaxInt64
	}
	return lowerBound(i+1) - 1
}

// Record adds one observation. Negative durations count as zero.
func (h *Histogram) Record(d time.Duration) {
	v := int64(d)
	if v < 0 {
		v = 0
	}
	h.counts[index(v)]++
	h.n++
	h.sum += float64(v)
	if v < h.min {
		h.min = v
	}
	if v > h.max {
		h.max = v
	}
}

// Count returns the number of observations.
func (h *Histogram) Count() uint64 { return h.n }

// Mean returns the average observation.
func (h *Histogram) Mean() time.Duration {
	if h.n == 0 {
		return 0
	}
	return time.Duration(h.sum / float64(h.n))
}

// Min returns the smallest observation.
func (h *Histogram) Min() time.Duration {
	if h.n == 0 {
		return 0
	}
	return time.Duration(h.min)
}

// Max returns the largest observation.
func (h *Histogram) Max() time.Duration { return time.Duration(h.max) }

// Quantile returns the value below which the fraction q of observations fall,
// accurate to the bucket resolution. q is clamped to [0, 1].
func (h *Histogram) Quantile(q float64) time.Duration {
	if h.n == 0 {
		return 0
	}
	if q <= 0 {
		return h.Min()
	}
	if q >= 1 {
		return h.Max()
	}
	rank := uint64(math.Ceil(q * float64(h.n)))
	var seen uint64
	for i, c := range h.counts {
		seen += c
		if seen >= rank {
			// Report the bucket's upper edge, but never beyond what was seen.
			v := upperBound(i)
			if v > h.max {
				v = h.max
			}
			if v < h.min {
				v = h.min
			}
			return time.Duration(v)
		}
	}
	return h.Max()
}

// Merge adds another histogram's observations to h.
func (h *Histogram) Merge(o *Histogram) {
	if o.n == 0 {
		return
	}
	for i, c := range o.counts {
		h.counts[i] += c
	}
	h.n += o.n
	h.sum += o.sum
	if o.min < h.min {
		h.min = o.min
	}
	if o.max > h.max {
		h.max = o.max
	}
}

// Summary is a fixed set of percentiles for reporting.
type Summary struct {
	Count                          uint64
	Mean, Min, P50, P90, P99, P999 time.Duration
	Max                            time.Duration
}

// Summarize computes the standard percentiles.
func (h *Histogram) Summarize() Summary {
	return Summary{
		Count: h.n, Mean: h.Mean(), Min: h.Min(),
		P50: h.Quantile(0.50), P90: h.Quantile(0.90), P99: h.Quantile(0.99), P999: h.Quantile(0.999),
		Max: h.Max(),
	}
}

func (s Summary) String() string {
	return fmt.Sprintf("n=%d mean=%v min=%v p50=%v p90=%v p99=%v p99.9=%v max=%v",
		s.Count, s.Mean.Round(time.Microsecond), s.Min.Round(time.Microsecond), s.P50.Round(time.Microsecond),
		s.P90.Round(time.Microsecond), s.P99.Round(time.Microsecond), s.P999.Round(time.Microsecond), s.Max.Round(time.Microsecond))
}
