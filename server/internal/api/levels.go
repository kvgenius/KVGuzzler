package api

import (
	"context"
	"net/http"
	"time"

	"github.com/gerp93/KVGuzzler/server/internal/runs"
)

// levelsLookback is how much history the resting and working levels are learned from (the same as the runs' level).
const levelsLookback = thresholdLookback

// levelsFresh is how long the learned levels are kept before they are worked out again: they move over weeks, and the table asks every few minutes.
const levelsFresh = 10 * time.Minute

type meterLevels struct {
	MeterID string `json:"meter_id"`
	// RestWatts is what the meter usually draws while resting.
	RestWatts float64 `json:"rest_watts"`
	// WorkingAboveWatts is the level above which it is working; null for a meter that barely changes (it is on, it does not work).
	WorkingAboveWatts *float64 `json:"working_above_watts"`
	Minutes           int      `json:"minutes"`
}

type levelsAnswer struct {
	Meters []meterLevels `json:"meters"`
	From   time.Time     `json:"from"`
	To     time.Time     `json:"to"`
}

// levels says, for every meter that has enough history, what it draws at rest and what level counts as working, so a table of live readings can
// show which meters are working right now. The same level the runs use. Each meter's own, never added to anything.
func (s *Server) levels(w http.ResponseWriter, r *http.Request) {
	out, err := s.levelsCache.get(r.Context(), s.now, levelsFresh, s.computeLevels)
	if err != nil {
		serverError(w, err)
		return
	}
	writeJSON(w, http.StatusOK, out)
}

// computeLevels learns every meter's levels from its last month of minutes.
func (s *Server) computeLevels(ctx context.Context) (*levelsAnswer, error) {
	on, _, err := s.enabledMeters(ctx)
	if err != nil {
		return nil, err
	}
	to := s.now().UTC().Truncate(time.Minute)
	from := to.Add(-levelsLookback)
	out := &levelsAnswer{Meters: []meterLevels{}, From: from, To: to}
	for _, m := range on {
		points, err := s.Store.MeterMinutes(ctx, m.ID, from, to)
		if err != nil {
			return nil, err
		}
		l, ok := runs.LevelsOf(points)
		if !ok {
			continue
		}
		ml := meterLevels{MeterID: m.ID, RestWatts: l.RestWatts, Minutes: l.Minutes}
		if l.HasWorking {
			t := l.WorkingAboveWatts
			ml.WorkingAboveWatts = &t
		}
		out.Meters = append(out.Meters, ml)
	}
	return out, nil
}
