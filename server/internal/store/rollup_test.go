package store

import (
	"context"
	"math"
	"math/rand"
	"path/filepath"
	"testing"
	"time"

	"github.com/gerp93/KVGuzzler/server/internal/model"
)

func closeTo(a, b float64) bool {
	return math.Abs(a-b) <= 1e-9*math.Max(1, math.Max(math.Abs(a), math.Abs(b)))
}

func ptrEq(a, b *float64) bool {
	if a == nil || b == nil {
		return a == nil && b == nil
	}
	return closeTo(*a, *b)
}

func sameTotals(a, b Totals) bool {
	return closeTo(a.KWh, b.KWh) && closeTo(a.PeakWatts, b.PeakWatts) && closeTo(a.MonitoredHours, b.MonitoredHours) && ptrEq(a.PeakAmps, b.PeakAmps) && ptrEq(a.MinWatts, b.MinWatts)
}

// rollupFixture is a store with `days` of minutes for two meters (random power, some minutes short of 30 s, one meter reporting no current), recorded up
// to `end`, rolled up as of `now`.
func rollupFixture(t *testing.T, days int, end time.Time) (*Store, []string) {
	t.Helper()
	st, err := Open(filepath.Join(t.TempDir(), "r.db"))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { st.Close() })
	ctx := context.Background()
	ids := []string{"a", "b"}
	for _, id := range ids {
		if err := st.UpsertMeter(ctx, model.Meter{ID: id, DeviceID: "d", Scope: model.ScopeCircuit, Label: id}); err != nil {
			t.Fatal(err)
		}
	}
	rng := rand.New(rand.NewSource(7))
	var rows []MinuteRow
	for ts := end.Add(-time.Duration(days) * 24 * time.Hour); ts.Before(end); ts = ts.Add(time.Minute) {
		for i, id := range ids {
			if rng.Intn(50) == 0 {
				continue // a minute nobody recorded
			}
			w := rng.Float64() * 800
			r := MinuteRow{MeterID: id, Minute: ts, AvgW: w, MaxW: w * 1.4, Seconds: 60}
			if rng.Intn(9) == 0 {
				r.Seconds = float64(5 + rng.Intn(50))
			}
			if i == 0 {
				a, m := w/120, w*1.4/120
				r.AvgA, r.MaxA = &a, &m
			}
			rows = append(rows, r)
		}
	}
	if err := st.AddMinutes(ctx, rows); err != nil {
		t.Fatal(err)
	}
	return st, ids
}

// raw runs f with the rollup switched off, so it answers from the minutes alone.
func raw[T any](st *Store, f func() T) T {
	saved := st.rolled.Load()
	st.rolled.Store(0)
	defer st.rolled.Store(saved)
	return f()
}

func checkSame(t *testing.T, st *Store, ids []string, from, to time.Time) {
	t.Helper()
	ctx := context.Background()
	for _, id := range ids {
		want := raw(st, func() Totals { x, _ := st.Totals(ctx, id, from, to); return x })
		got, err := st.Totals(ctx, id, from, to)
		if err != nil || !sameTotals(want, got) {
			t.Fatalf("Totals(%s, %v, %v): rollup %+v (%v), minutes %+v", id, from, to, got, err, want)
		}
		for _, b := range []model.Bucket{model.BucketHour, model.BucketDay} {
			wantS := raw(st, func() []model.Point { x, _ := st.Series(ctx, id, from, to, b, time.UTC); return x })
			gotS, err := st.Series(ctx, id, from, to, b, time.UTC)
			if err != nil || len(wantS) != len(gotS) {
				t.Fatalf("Series(%s, %v): %d points against %d (%v)", b, id, len(gotS), len(wantS), err)
			}
			for i := range wantS {
				w, g := wantS[i], gotS[i]
				if !w.T.Equal(g.T) || !closeTo(w.AvgWatts, g.AvgWatts) || !closeTo(w.MaxWatts, g.MaxWatts) || !closeTo(w.KWh, g.KWh) || !ptrEq(w.MaxAmps, g.MaxAmps) {
					t.Fatalf("Series(%s, %s) point %d: rollup %+v, minutes %+v", b, id, i, g, w)
				}
			}
		}
	}
	wantH := raw(st, func() map[int64]float64 { x, _ := st.HourlyKWh(ctx, ids, from, to); return x })
	gotH, err := st.HourlyKWh(ctx, ids, from, to)
	if err != nil || len(wantH) != len(gotH) {
		t.Fatalf("HourlyKWh: %d hours against %d (%v)", len(gotH), len(wantH), err)
	}
	for h, w := range wantH {
		if !closeTo(w, gotH[h]) {
			t.Fatalf("HourlyKWh hour %d: rollup %v, minutes %v", h, gotH[h], w)
		}
	}
}

func TestRollupAnswersLikeTheMinutes(t *testing.T) {
	end := time.Date(2026, 12, 10, 13, 17, 0, 0, time.UTC)
	st, ids := rollupFixture(t, 6, end)
	ctx := context.Background()
	did, err := st.RollUp(ctx, end)
	if err != nil || !did {
		t.Fatalf("RollUp: %v %v", did, err)
	}
	if got, want := st.rolled.Load(), time.Date(2026, 12, 10, 13, 0, 0, 0, time.UTC).Unix(); got != want {
		t.Fatalf("rolled through %d, want %d (the hour that is over, not the one being recorded)", got, want)
	}
	start := end.Add(-6 * 24 * time.Hour)
	cases := []struct{ from, to time.Time }{
		{start, end}, // everything
		{start.Add(-48 * time.Hour), end.Add(5 * time.Hour)},                                            // before the data and into the future
		{time.Date(2026, 12, 5, 0, 0, 0, 0, time.UTC), time.Date(2026, 12, 8, 0, 0, 0, 0, time.UTC)},    // whole hours
		{time.Date(2026, 12, 5, 3, 20, 0, 0, time.UTC), time.Date(2026, 12, 8, 17, 41, 0, 0, time.UTC)}, // ragged ends
		{time.Date(2026, 12, 6, 3, 20, 0, 0, time.UTC), time.Date(2026, 12, 6, 3, 50, 0, 0, time.UTC)},  // inside one hour
		{time.Date(2026, 12, 9, 22, 0, 0, 0, time.UTC), end},                                            // up to the unrolled hour
		{time.Date(2026, 12, 10, 13, 0, 0, 0, time.UTC), end},                                           // only the unrolled hour
		{time.Date(2026, 12, 6, 0, 0, 0, 0, time.UTC), time.Date(2026, 12, 6, 0, 0, 0, 0, time.UTC)},    // empty
		{time.Date(2026, 12, 8, 0, 0, 0, 0, time.UTC), time.Date(2026, 12, 6, 0, 0, 0, 0, time.UTC)},    // backwards
	}
	for _, c := range cases {
		checkSame(t, st, ids, c.from, c.to)
	}
}

func TestWholeHoursAreAnsweredFromTheRollup(t *testing.T) {
	end := time.Date(2026, 12, 10, 13, 17, 0, 0, time.UTC)
	st, _ := rollupFixture(t, 2, end)
	ctx := context.Background()
	if _, err := st.RollUp(ctx, end); err != nil {
		t.Fatal(err)
	}
	from, to := time.Date(2026, 12, 9, 2, 0, 0, 0, time.UTC), time.Date(2026, 12, 9, 6, 0, 0, 0, time.UTC)
	before, _ := st.Totals(ctx, "a", from, to)
	// One kWh is 3.6 million watt-seconds. Nothing but the rollup knows about it.
	if _, err := st.db.Exec(`UPDATE minutes_hourly SET ws = ws + 3600000 WHERE meter_id = 'a' AND hour = ?`, time.Date(2026, 12, 9, 3, 0, 0, 0, time.UTC).Unix()); err != nil {
		t.Fatal(err)
	}
	after, _ := st.Totals(ctx, "a", from, to)
	if !closeTo(after.KWh-before.KWh, 1) {
		t.Fatalf("a whole-hour period moved by %v kWh when its rollup moved by 1: it was not read from the rollup", after.KWh-before.KWh)
	}
	// A period that cuts into the hour reads that hour from the minutes.
	cut, _ := st.Totals(ctx, "a", from.Add(90*time.Minute), to)
	if want := raw(st, func() Totals { x, _ := st.Totals(ctx, "a", from.Add(90*time.Minute), to); return x }); !sameTotals(cut, want) {
		t.Fatalf("a period cutting into an hour: %+v, from the minutes %+v", cut, want)
	}
}

func TestRollupFollowsHistoryStart(t *testing.T) {
	end := time.Date(2026, 12, 10, 13, 17, 0, 0, time.UTC)
	st, ids := rollupFixture(t, 4, end)
	ctx := context.Background()
	if _, err := st.RollUp(ctx, end); err != nil {
		t.Fatal(err)
	}
	if err := st.SetHistoryStart(ctx, "2026-12-08", time.Date(2026, 12, 8, 0, 0, 0, 0, time.UTC)); err != nil {
		t.Fatal(err)
	}
	checkSame(t, st, ids, end.Add(-4*24*time.Hour), end)
}

func TestRollupIsKeptWhenOldMinutesChange(t *testing.T) {
	end := time.Date(2026, 12, 10, 13, 17, 0, 0, time.UTC)
	st, ids := rollupFixture(t, 3, end)
	ctx := context.Background()
	if _, err := st.RollUp(ctx, end); err != nil {
		t.Fatal(err)
	}
	from := end.Add(-3 * 24 * time.Hour)
	// A minute in an hour already rolled up, written one at a time and in a batch.
	if err := st.AddMinute(ctx, "a", time.Date(2026, 12, 9, 10, 30, 0, 0, time.UTC), 5000, 9000, 60); err != nil {
		t.Fatal(err)
	}
	checkSame(t, st, ids, from, end)
	cur := 12.5
	if err := st.AddMinutes(ctx, []MinuteRow{
		{MeterID: "b", Minute: time.Date(2026, 12, 8, 4, 1, 0, 0, time.UTC), AvgW: 7000, MaxW: 8000, Seconds: 40, MaxA: &cur, AvgA: &cur},
		{MeterID: "a", Minute: time.Date(2026, 12, 10, 13, 5, 0, 0, time.UTC), AvgW: 10, MaxW: 20, Seconds: 30}, // the hour being recorded: not rolled up
	}); err != nil {
		t.Fatal(err)
	}
	checkSame(t, st, ids, from, end)
	// A minute in a brand new hour in the past (a history written back in time) is picked up too.
	if err := st.AddMinute(ctx, "a", from.Add(-5*time.Hour), 100, 200, 60); err != nil {
		t.Fatal(err)
	}
	checkSame(t, st, ids, from.Add(-24*time.Hour), end)
}

func TestRollupSurvivesPairingTwoClamps(t *testing.T) {
	end := time.Date(2026, 12, 10, 13, 17, 0, 0, time.UTC)
	st, ids := rollupFixture(t, 3, end)
	ctx := context.Background()
	if _, err := st.RollUp(ctx, end); err != nil {
		t.Fatal(err)
	}
	if err := st.mergeLegHistory(ctx, "a", "b"); err != nil {
		t.Fatal(err)
	}
	checkSame(t, st, ids, end.Add(-3*24*time.Hour), end)
	if tot, _ := st.Totals(ctx, "b", end.Add(-3*24*time.Hour), end); tot.KWh != 0 {
		t.Fatalf("the second leg still has %v kWh of its own", tot.KWh)
	}
}

func TestRollupContinuesAfterARestartAndGrows(t *testing.T) {
	end := time.Date(2026, 12, 10, 13, 17, 0, 0, time.UTC)
	st, ids := rollupFixture(t, 3, end)
	ctx := context.Background()
	if _, err := st.RollUp(ctx, end); err != nil {
		t.Fatal(err)
	}
	through := st.rolled.Load()
	path := filepath.Join(filepath.Dir(st.secrets.path), "r.db")
	st.Close()
	again, err := Open(path)
	if err != nil {
		t.Fatal(err)
	}
	defer again.Close()
	if again.rolled.Load() != through {
		t.Fatalf("after a restart the rollup goes through %d, want %d", again.rolled.Load(), through)
	}
	// Two more hours are recorded and then over.
	later := end.Add(2 * time.Hour)
	var rows []MinuteRow
	for ts := end; ts.Before(later); ts = ts.Add(time.Minute) {
		rows = append(rows, MinuteRow{MeterID: "a", Minute: ts, AvgW: 100, MaxW: 150, Seconds: 60})
	}
	if err := again.AddMinutes(ctx, rows); err != nil {
		t.Fatal(err)
	}
	if did, err := again.RollUp(ctx, later); err != nil || !did {
		t.Fatalf("RollUp: %v %v", did, err)
	}
	if did, err := again.RollUp(ctx, later); err != nil || did {
		t.Fatalf("a second RollUp with nothing new did something: %v %v", did, err)
	}
	checkSame(t, again, ids, end.Add(-3*24*time.Hour), later)
}

func TestHistoryReadsDoNotWaitForTheWritingConnection(t *testing.T) {
	end := time.Date(2026, 12, 10, 13, 17, 0, 0, time.UTC)
	st, ids := rollupFixture(t, 1, end)
	if st.rdb == nil {
		t.Skip("no read pool on this path")
	}
	ctx := context.Background()
	// Hold the writing connection, as a long transaction would.
	tx, err := st.db.BeginTx(ctx, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer tx.Rollback()
	done := make(chan error, 1)
	go func() {
		_, err := st.Totals(ctx, ids[0], end.Add(-24*time.Hour), end)
		done <- err
	}()
	select {
	case err := <-done:
		if err != nil {
			t.Fatal(err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("a history read waited for the writing connection")
	}
}
