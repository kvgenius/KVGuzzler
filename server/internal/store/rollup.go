package store

import (
	"context"
	"database/sql"
	"strconv"
	"time"
)

// The hourly rollup. A month of one meter is 43,200 minute rows, and the dashboard asks for months of every meter several times over; what it
// wants from them (energy, highest reading, covered time, highest current, lowest whole minute) can be added up per hour once, and a month is
// then 720 rows. Only hours that are over are rolled up (`rolled` is the first hour that is not), so the figures are the same ones the minutes
// give: the hours at the two ends of a period, and anything not rolled up yet, are read from the minutes as before.
//
// The minutes stay the truth. The rollup is rebuilt from them whenever they change under it: a minute written into an hour that is already
// rolled up (a late write, a history seeded for the past) refreshes that hour, and pairing two clamps rebuilds both meters' hours.
const rollupSchema = `
CREATE TABLE IF NOT EXISTS minutes_hourly (
  meter_id TEXT NOT NULL,
  hour     INTEGER NOT NULL,
  ws       REAL NOT NULL,
  max_w    REAL NOT NULL,
  seconds  REAL NOT NULL,
  max_a    REAL,
  min_w    REAL,
  PRIMARY KEY (meter_id, hour)
) WITHOUT ROWID;`

const (
	rollupThroughKey = "rollup_through"
	// rollupSettle is how long after an hour ends it is rolled up: the minute being written when the hour turned has been saved by then.
	rollupSettle = 2 * time.Minute
	// rollupChunk is how much history is rolled up in one transaction, so catching up on a long history never holds the one writing connection for long.
	rollupChunk = 7 * 24 * 3600
)

// hourSelect is the rollup of one meter's minutes: the same sums the queries over minutes make, per hour.
const hourSelect = `SELECT meter_id, (minute / 3600) * 3600, SUM(avg_w * seconds), MAX(max_w), SUM(seconds), MAX(max_a), MIN(CASE WHEN seconds >= 30 THEN avg_w END)
FROM minutes WHERE meter_id = ? AND minute >= ? AND minute < ? GROUP BY 2`

func hourFloor(u int64) int64 { return u / 3600 * 3600 }

func hourCeil(u int64) int64 {
	if f := hourFloor(u); f != u {
		return f + 3600
	}
	return u
}

type unixSpan struct{ from, to int64 }

// split cuts [from, to) into the part the rollup can answer, [midFrom, midTo) (whole hours that are over), and the parts that must be read from the
// minutes. With nothing rolled up that is all of it.
func (s *Store) split(from, to int64) (raw []unixSpan, midFrom, midTo int64, ok bool) {
	if to <= from {
		return nil, 0, 0, false
	}
	w := s.rolled.Load()
	midFrom, midTo = hourCeil(from), hourFloor(to)
	if midTo > w {
		midTo = w
	}
	if w == 0 || midTo <= midFrom {
		return []unixSpan{{from, to}}, 0, 0, false
	}
	if from < midFrom {
		raw = append(raw, unixSpan{from, midFrom})
	}
	if midTo < to {
		raw = append(raw, unixSpan{midTo, to})
	}
	return raw, midFrom, midTo, true
}

type execer interface {
	ExecContext(ctx context.Context, query string, args ...any) (sql.Result, error)
}

// refreshHour rebuilds one meter's rollup of one hour from its minutes. The hour has a row in `minutes` (that is why it is being refreshed), so the
// replace never leaves it empty.
func refreshHour(ctx context.Context, db execer, meterID string, hour int64) error {
	_, err := db.ExecContext(ctx, `INSERT OR REPLACE INTO minutes_hourly(meter_id, hour, ws, max_w, seconds, max_a, min_w) `+hourSelect, meterID, hour, hour+3600)
	return err
}

// rebuildMeterRollup throws away a meter's rollup and makes it again from its minutes, for every hour that is rolled up. Callers hold rollMu for writing.
func rebuildMeterRollup(ctx context.Context, tx *sql.Tx, meterID string, rolled int64) error {
	if _, err := tx.ExecContext(ctx, `DELETE FROM minutes_hourly WHERE meter_id = ?`, meterID); err != nil {
		return err
	}
	if rolled == 0 {
		return nil
	}
	_, err := tx.ExecContext(ctx, `INSERT OR REPLACE INTO minutes_hourly(meter_id, hour, ws, max_w, seconds, max_a, min_w) `+hourSelect, meterID, int64(0), rolled)
	return err
}

// loadRollup reads how far the rollup goes, when the database is opened.
func (s *Store) loadRollup(ctx context.Context) error {
	v, ok, err := s.Meta(ctx, rollupThroughKey)
	if err != nil || !ok {
		return err
	}
	n, err := strconv.ParseInt(v, 10, 64)
	if err != nil || n < 0 {
		return nil // an unreadable mark means nothing is rolled up; it is built again
	}
	s.rolled.Store(n)
	return nil
}

// RollUp rolls up every hour that is over (and settled) and not rolled up yet, a week at a time, and says whether it did anything. The first run on a
// long history takes a while; each step is a short transaction, so recording goes on between them.
func (s *Store) RollUp(ctx context.Context, now time.Time) (bool, error) {
	target := hourFloor(now.Add(-rollupSettle).Unix())
	did := false
	for ctx.Err() == nil {
		from := s.rolled.Load()
		if from == 0 {
			var first sql.NullInt64
			if err := s.db.QueryRowContext(ctx, firstDataSQL, 0).Scan(&first); err != nil {
				return did, err
			}
			if !first.Valid {
				return did, nil
			}
			from = hourFloor(first.Int64)
		}
		if from >= target {
			return did, nil
		}
		to := from + rollupChunk
		if to > target {
			to = target
		}
		if err := s.rollChunk(ctx, from, to); err != nil {
			return did, err
		}
		did = true
	}
	return did, ctx.Err()
}

func (s *Store) rollChunk(ctx context.Context, from, to int64) error {
	s.rollMu.Lock()
	defer s.rollMu.Unlock()
	ids, err := s.meterIDs(ctx)
	if err != nil {
		return err
	}
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer tx.Rollback()
	for _, id := range ids {
		if _, err := tx.ExecContext(ctx, `INSERT OR REPLACE INTO minutes_hourly(meter_id, hour, ws, max_w, seconds, max_a, min_w) `+hourSelect, id, from, to); err != nil {
			return err
		}
	}
	if _, err := tx.ExecContext(ctx, `INSERT INTO meta(key, value) VALUES (?, ?) ON CONFLICT(key) DO UPDATE SET value = excluded.value`, rollupThroughKey, strconv.FormatInt(to, 10)); err != nil {
		return err
	}
	if err := tx.Commit(); err != nil {
		return err
	}
	s.rolled.Store(to) // after the commit: a reader never trusts hours that are not there yet
	return nil
}

func (s *Store) meterIDs(ctx context.Context) ([]string, error) {
	rows, err := s.db.QueryContext(ctx, `SELECT id FROM meters`)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []string
	for rows.Next() {
		var id string
		if err := rows.Scan(&id); err != nil {
			return nil, err
		}
		out = append(out, id)
	}
	return out, rows.Err()
}

// RunRollup keeps the rollup up to date until ctx ends: at once, then every few minutes.
func (s *Store) RunRollup(ctx context.Context, logf func(string, ...any)) {
	t := time.NewTicker(time.Minute)
	defer t.Stop()
	for {
		start := time.Now()
		if did, err := s.RollUp(ctx, time.Now()); err != nil {
			if ctx.Err() == nil {
				logf("rollup: %v", err)
			}
		} else if did && time.Since(start) > 5*time.Second {
			logf("rollup: caught up in %s", time.Since(start).Round(time.Millisecond))
		}
		select {
		case <-ctx.Done():
			return
		case <-t.C:
		}
	}
}
