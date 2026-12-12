package api

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"math"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"sync/atomic"
	"testing"
	"time"

	"github.com/gerp93/KVGuzzler/server/internal/collector"
	"github.com/gerp93/KVGuzzler/server/internal/model"
	"github.com/gerp93/KVGuzzler/server/internal/store"
)

// jsonClose says whether two decoded JSON values are the same, numbers to within the rounding of adding them up in a different order.
func jsonClose(a, b any) bool {
	switch x := a.(type) {
	case float64:
		y, ok := b.(float64)
		return ok && math.Abs(x-y) <= 1e-9*math.Max(1, math.Max(math.Abs(x), math.Abs(y)))
	case map[string]any:
		y, ok := b.(map[string]any)
		if !ok || len(x) != len(y) {
			return false
		}
		for k, v := range x {
			if w, found := y[k]; !found || !jsonClose(v, w) {
				return false
			}
		}
		return true
	case []any:
		y, ok := b.([]any)
		if !ok || len(x) != len(y) {
			return false
		}
		for i := range x {
			if !jsonClose(x[i], y[i]) {
				return false
			}
		}
		return true
	default:
		return fmt.Sprint(a) == fmt.Sprint(b)
	}
}

func fetchJSON(t *testing.T, url string) any {
	t.Helper()
	r, err := http.Get(url)
	if err != nil {
		t.Fatal(err)
	}
	defer r.Body.Close()
	raw, _ := io.ReadAll(r.Body)
	if r.StatusCode != 200 {
		t.Fatalf("GET %s: %d %s", url, r.StatusCode, raw)
	}
	var v any
	if err := json.Unmarshal(raw, &v); err != nil {
		t.Fatalf("GET %s: %v", url, err)
	}
	return v
}

// Rolling the hours up changes how the figures are found, never the figures.
func TestTheHourlyRollupDoesNotChangeAnAnswer(t *testing.T) {
	ctx := context.Background()
	st, err := store.Open(filepath.Join(t.TempDir(), "h.db"))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { st.Close() })
	if err := st.UpsertDevice(ctx, model.Device{ID: "d", Kind: "refoss", Name: "d"}); err != nil {
		t.Fatal(err)
	}
	for _, id := range []string{"charger", "fridge", "ma", "mb"} {
		scope := model.ScopeCircuit
		if id[0] == 'm' {
			scope = model.ScopeMains
		}
		if err := st.UpsertMeter(ctx, model.Meter{ID: id, DeviceID: "d", Scope: scope, Label: id}); err != nil {
			t.Fatal(err)
		}
	}
	loc, err := time.LoadLocation("America/Chicago") // a zone whose days start at 05:00 or 06:00 UTC, across a clock change
	if err != nil {
		t.Skip("no time zone data")
	}
	start := time.Date(2026, 10, 30, 3, 7, 0, 0, time.UTC)
	now := time.Date(2026, 11, 8, 15, 42, 0, 0, time.UTC)
	var rows []store.MinuteRow
	for at := start; at.Before(now); at = at.Add(time.Minute) {
		m := at.Hour()*60 + at.Minute()
		w := 3.0
		if m >= 1100 && m < 1220 {
			w = 7200
		}
		rows = append(rows,
			store.MinuteRow{MeterID: "charger", Minute: at, AvgW: w, MaxW: w, Seconds: 60, AvgA: amps(w / 240), MaxA: amps(w/240 + 1)},
			store.MinuteRow{MeterID: "fridge", Minute: at, AvgW: 90 + float64(m%7), MaxW: 95, Seconds: float64(40 + m%21)},
			store.MinuteRow{MeterID: "ma", Minute: at, AvgW: 500 + w, MaxW: 600 + w, Seconds: 60},
			store.MinuteRow{MeterID: "mb", Minute: at, AvgW: 400, MaxW: 410, Seconds: 60})
	}
	if err := st.AddMinutes(ctx, rows); err != nil {
		t.Fatal(err)
	}
	var clock atomic.Int64
	clock.Store(now.Unix())
	api := &Server{Store: st, Collector: collector.New(st, time.Second), Loc: loc, Version: "test", Now: func() time.Time { return time.Unix(clock.Load(), 0) }}
	srv := httptest.NewServer(api.Handler())
	t.Cleanup(srv.Close)
	put(t, srv.URL+"/api/v1/rates", `{"mode":"one","fixed_rate":"0.20","currency":"USD"}`)

	q := func(from, to time.Time) string {
		return fmt.Sprintf("from=%s&to=%s", from.UTC().Format(time.RFC3339), to.UTC().Format(time.RFC3339))
	}
	urls := []string{
		"/api/v1/summary?" + q(start, now),
		"/api/v1/summary?" + q(time.Date(2026, 11, 2, 0, 0, 0, 0, loc), time.Date(2026, 11, 7, 0, 0, 0, 0, loc)),
		"/api/v1/summary?" + q(time.Date(2026, 11, 1, 1, 30, 0, 0, loc), now),
		"/api/v1/series?meter_id=charger&bucket=day&" + q(start, now),
		"/api/v1/series?meter_id=ma&bucket=hour&" + q(start, now),
		"/api/v1/carbon/series?" + q(start, now),
		"/api/v1/history",
		"/api/v1/meters/charger/runs?" + q(start, now),
		"/api/v1/anomalies",
	}
	before := make([]any, len(urls))
	for i, u := range urls {
		before[i] = fetchJSON(t, srv.URL+u)
	}
	if did, err := st.RollUp(ctx, now); err != nil || !did {
		t.Fatalf("RollUp: %v %v", did, err)
	}
	api.dropCaches()
	for i, u := range urls {
		if got := fetchJSON(t, srv.URL+u); !jsonClose(before[i], got) {
			t.Errorf("GET %s changed when the hours were rolled up:\n before %v\n after  %v", u, before[i], got)
		}
	}
}

func TestStaleCacheServesTheOldAnswerWhileTheNextIsMade(t *testing.T) {
	var c staleCache[int]
	var calls atomic.Int32
	release := make(chan struct{})
	now := time.Unix(1000, 0)
	clock := func() time.Time { return now }
	compute := func(context.Context) (*int, error) {
		n := int(calls.Add(1))
		if n > 1 {
			<-release
		}
		return &n, nil
	}
	ctx := context.Background()
	v, _ := c.get(ctx, clock, time.Minute, compute)
	if *v != 1 {
		t.Fatalf("first answer %d", *v)
	}
	if v, _ = c.get(ctx, clock, time.Minute, compute); *v != 1 || calls.Load() != 1 {
		t.Fatalf("a fresh answer was worked out again: %d, %d calls", *v, calls.Load())
	}
	now = now.Add(2 * time.Minute)
	if v, _ = c.get(ctx, clock, time.Minute, compute); *v != 1 {
		t.Fatalf("an old answer was not given at once: %d", *v)
	}
	if v, _ = c.get(ctx, clock, time.Minute, compute); *v != 1 {
		t.Fatalf("still making the next one, the old answer should be given: %d", *v)
	}
	close(release)
	deadline := time.Now().Add(5 * time.Second)
	for {
		if v, _ = c.get(ctx, clock, time.Minute, compute); *v == 2 {
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("the new answer never arrived (still %d, %d calls)", *v, calls.Load())
		}
		time.Sleep(10 * time.Millisecond)
	}
	if calls.Load() != 2 {
		t.Fatalf("%d calls, want 2: one refresh at a time", calls.Load())
	}
	c.drop()
	if v, _ = c.get(ctx, clock, time.Minute, compute); *v != 3 {
		t.Fatalf("after a drop the next request works out a new answer: %d", *v)
	}
}

func TestParallelDoFillsEveryPlaceAndStopsOnTheFirstError(t *testing.T) {
	out := make([]int, 50)
	var running, most atomic.Int32
	if err := parallelDo(context.Background(), len(out), func(_ context.Context, i int) error {
		n := running.Add(1)
		for {
			m := most.Load()
			if n <= m || most.CompareAndSwap(m, n) {
				break
			}
		}
		time.Sleep(time.Millisecond)
		out[i] = i * 2
		running.Add(-1)
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	for i, v := range out {
		if v != i*2 {
			t.Fatalf("place %d holds %d", i, v)
		}
	}
	if most.Load() > readParallel {
		t.Fatalf("%d at once, the limit is %d", most.Load(), readParallel)
	}
	boom := fmt.Errorf("boom")
	var started atomic.Int32
	err := parallelDo(context.Background(), 1000, func(_ context.Context, i int) error {
		started.Add(1)
		if i == 5 {
			return boom
		}
		time.Sleep(time.Millisecond)
		return nil
	})
	if err != boom || started.Load() > 100 {
		t.Fatalf("err %v after %d started: the first error should stop the rest", err, started.Load())
	}
}
