package metrics

import (
	"math"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
)

func render(t *testing.T, r *Registry) string {
	t.Helper()
	var sb strings.Builder
	if err := r.WriteText(&sb); err != nil {
		t.Fatal(err)
	}
	return sb.String()
}

func TestCounter(t *testing.T) {
	r := NewRegistry()
	c := r.NewCounter("jobs_total", "Jobs run.")
	c.Inc()
	c.Add(2.5)
	if c.Value() != 3.5 {
		t.Fatalf("value = %v", c.Value())
	}
	want := "# HELP jobs_total Jobs run.\n# TYPE jobs_total counter\njobs_total 3.5\n"
	if got := render(t, r); got != want {
		t.Fatalf("got:\n%s", got)
	}
	defer func() {
		if recover() == nil {
			t.Fatal("negative Add did not panic")
		}
	}()
	c.Add(-1)
}

func TestCounterVecLabelsAndOrdering(t *testing.T) {
	r := NewRegistry()
	cv := r.NewCounterVec("requests_total", "Requests.", "method", "code")
	cv.With("GET", "200").Inc()
	cv.With("GET", "200").Inc()
	cv.With("PUT", "500").Inc()
	cv.With("GET", "404").Add(3)
	out := render(t, r)
	for _, want := range []string{
		`requests_total{method="GET",code="200"} 2`,
		`requests_total{method="GET",code="404"} 3`,
		`requests_total{method="PUT",code="500"} 1`,
	} {
		if !strings.Contains(out, want) {
			t.Errorf("missing %q in:\n%s", want, out)
		}
	}
	if strings.Index(out, `"404"`) > strings.Index(out, `"500"`) {
		t.Error("children are not rendered in a stable order")
	}
}

func TestLabelEscaping(t *testing.T) {
	r := NewRegistry()
	r.NewCounterVec("c", "h", "path").With("a\"b\\c\nd").Inc()
	if out := render(t, r); !strings.Contains(out, `path="a\"b\\c\nd"`) {
		t.Fatalf("labels not escaped:\n%s", out)
	}
}

func TestWrongLabelCountPanics(t *testing.T) {
	r := NewRegistry()
	cv := r.NewCounterVec("c", "h", "a", "b")
	defer func() {
		if recover() == nil {
			t.Fatal("expected panic")
		}
	}()
	cv.With("only-one")
}

func TestGauge(t *testing.T) {
	r := NewRegistry()
	g := r.NewGauge("temp", "Temperature.")
	g.Set(10)
	g.Inc()
	g.Dec()
	g.Add(-4)
	if g.Value() != 6 {
		t.Fatalf("value = %v", g.Value())
	}
	if out := render(t, r); !strings.Contains(out, "temp 6\n") {
		t.Fatalf("out = %s", out)
	}
}

func TestGaugeFuncSampledAtScrapeTime(t *testing.T) {
	r := NewRegistry()
	n := 0.0
	r.NewGaugeFunc("depth", "Queue depth.", func() float64 { n++; return n })
	if !strings.Contains(render(t, r), "depth 1\n") || !strings.Contains(render(t, r), "depth 2\n") {
		t.Fatal("gauge func not re-evaluated per render")
	}
}

func TestHistogram(t *testing.T) {
	r := NewRegistry()
	h := r.NewHistogramVec("latency_seconds", "Latency.", []float64{0.1, 1, 10}, "op").With("get")
	for _, v := range []float64{0.05, 0.1, 0.5, 5, 50} {
		h.Observe(v)
	}
	if h.Count() != 5 || math.Abs(h.Sum()-55.65) > 1e-9 {
		t.Fatalf("count=%d sum=%v", h.Count(), h.Sum())
	}
	out := render(t, r)
	for _, want := range []string{
		`latency_seconds_bucket{op="get",le="0.1"} 2`, // 0.05 and 0.1 (bounds are inclusive)
		`latency_seconds_bucket{op="get",le="1"} 3`,
		`latency_seconds_bucket{op="get",le="10"} 4`,
		`latency_seconds_bucket{op="get",le="+Inf"} 5`,
		`latency_seconds_sum{op="get"} 55.65`,
		`latency_seconds_count{op="get"} 5`,
	} {
		if !strings.Contains(out, want) {
			t.Errorf("missing %q in:\n%s", want, out)
		}
	}
}

func TestHistogramBoundsMustIncrease(t *testing.T) {
	defer func() {
		if recover() == nil {
			t.Fatal("expected panic")
		}
	}()
	NewRegistry().NewHistogramVec("h", "h", []float64{1, 1, 2})
}

func TestDuplicateNamePanics(t *testing.T) {
	r := NewRegistry()
	r.NewCounter("x", "h")
	defer func() {
		if recover() == nil {
			t.Fatal("expected panic")
		}
	}()
	r.NewGauge("x", "h")
}

func TestConcurrentUpdates(t *testing.T) {
	r := NewRegistry()
	cv := r.NewCounterVec("c", "h", "k")
	h := r.NewHistogramVec("h", "h", nil).With()
	var wg sync.WaitGroup
	for i := 0; i < 8; i++ {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			for j := 0; j < 1000; j++ {
				cv.With(string(rune('a' + i%3))).Inc()
				h.Observe(0.001)
			}
		}(i)
	}
	wg.Wait()
	total := cv.With("a").Value() + cv.With("b").Value() + cv.With("c").Value()
	if total != 8000 || h.Count() != 8000 {
		t.Fatalf("total=%v count=%d", total, h.Count())
	}
}

func TestHTTPHandler(t *testing.T) {
	r := NewRegistry()
	r.NewCounter("up_total", "Ups.").Inc()
	rec := httptest.NewRecorder()
	r.Handler().ServeHTTP(rec, httptest.NewRequest("GET", "/metrics", nil))
	if rec.Code != 200 || !strings.HasPrefix(rec.Header().Get("Content-Type"), "text/plain; version=0.0.4") {
		t.Fatalf("code=%d type=%q", rec.Code, rec.Header().Get("Content-Type"))
	}
	if !strings.Contains(rec.Body.String(), "up_total 1") {
		t.Fatalf("body = %s", rec.Body)
	}
}
