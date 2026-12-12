package store

import (
	"context"
	"database/sql"
	"errors"

	"github.com/gerp93/KVGuzzler/server/internal/model"
)

// How a Refoss monitor's clamps are wired is the user's to say, because the monitor cannot know: which way a clamp sits (its sign), and which
// two inputs are the two legs of one 240 V breaker (one circuit, the two added). A meter that has a partner reports both legs; the partner
// is switched off so it is not shown or counted on its own.

func (s *Store) isRefossMeter(ctx context.Context, ch model.Meter) (bool, error) {
	var kind string
	err := s.db.QueryRowContext(ctx, `SELECT kind FROM devices WHERE id = ?`, ch.DeviceID).Scan(&kind)
	if errors.Is(err, sql.ErrNoRows) {
		return false, nil
	}
	return kind == "refoss", err
}

// WiringChange is what to change about a Refoss meter; nil leaves a thing alone.
type WiringChange struct {
	Invert *bool
	// SetPair says PairWith is meant: a nil PairWith then unpairs.
	SetPair  bool
	PairWith *string
	// Type is what the meter is: the house (a monitor on the main panel measures the mains), a sub-panel's feed, or one circuit.
	Type *model.MeterType
}

// SetMeterWiring changes the sign, the pairing and the type of a Refoss meter and returns it.
func (s *Store) SetMeterWiring(ctx context.Context, id string, ch WiringChange) (model.Meter, error) {
	c, err := s.Meter(ctx, id)
	if err != nil {
		return model.Meter{}, err
	}
	isRefoss, err := s.isRefossMeter(ctx, c)
	if err != nil {
		return model.Meter{}, err
	}
	if !isRefoss {
		return model.Meter{}, invalid("Only a Refoss monitor's meters can have their clamp flipped, paired or given a type.")
	}

	if ch.Type != nil {
		// The house is the mains; a sub-panel's feed and a circuit are both circuits, told apart by the saved type.
		scope, saved := model.ScopeCircuit, any(string(*ch.Type))
		switch *ch.Type {
		case model.TypeHouse:
			scope, saved = model.ScopeMains, nil
		case model.TypeSubPanel, model.TypeCircuit:
		default:
			return model.Meter{}, invalid("A Refoss meter is the house, a sub-panel or a circuit.")
		}
		if _, err := s.db.ExecContext(ctx, `UPDATE meters SET scope = ?, type = ? WHERE id = ?`, string(scope), saved, id); err != nil {
			return model.Meter{}, err
		}
		if scope == model.ScopeMains {
			if err := s.forgetPlace(ctx, id); err != nil {
				return model.Meter{}, err
			}
		}
	}
	if ch.Invert != nil {
		v := 0
		if *ch.Invert {
			v = 1
		}
		if _, err := s.db.ExecContext(ctx, `UPDATE meters SET invert = ? WHERE id = ?`, v, id); err != nil {
			return model.Meter{}, err
		}
	}
	if ch.SetPair {
		if err := s.setPair(ctx, c, ch.PairWith); err != nil {
			return model.Meter{}, err
		}
	}
	return s.Meter(ctx, id)
}

func (s *Store) setPair(ctx context.Context, c model.Meter, with *string) error {
	// Let go of the old partner first: it comes back as a meter of its own.
	if c.PairWith != nil {
		if _, err := s.db.ExecContext(ctx, `UPDATE meters SET enabled = 1 WHERE id = ?`, *c.PairWith); err != nil {
			return err
		}
		if _, err := s.db.ExecContext(ctx, `UPDATE meters SET pair_with = NULL WHERE id = ?`, c.ID); err != nil {
			return err
		}
	}
	if with == nil || *with == "" {
		return nil
	}
	if *with == c.ID {
		return invalid("A meter cannot be paired with itself.")
	}
	other, err := s.Meter(ctx, *with)
	if errors.Is(err, ErrNotFound) {
		return invalid("There is no such meter to pair with.")
	}
	if err != nil {
		return err
	}
	if other.DeviceID != c.DeviceID {
		return invalid("The two legs of a breaker must be on the same monitor.")
	}
	if other.PairWith != nil {
		return conflict("%s is already paired with another input. Unpair it first.", other.Label)
	}
	var owners int
	if err := s.db.QueryRowContext(ctx, `SELECT COUNT(*) FROM meters WHERE pair_with = ? AND id <> ?`, other.ID, c.ID).Scan(&owners); err != nil {
		return err
	}
	if owners > 0 {
		return conflict("%s is already the second leg of another circuit. Unpair that one first.", other.Label)
	}
	var mine int
	if err := s.db.QueryRowContext(ctx, `SELECT COUNT(*) FROM meters WHERE pair_with = ?`, c.ID).Scan(&mine); err != nil {
		return err
	}
	if mine > 0 {
		return conflict("%s is already the second leg of another circuit, so it cannot have a partner of its own.", c.Label)
	}
	// What each clamp recorded on its own, before they were one circuit, is that circuit's history: it is added together, or the circuit would
	// read only one leg for as far back as they were apart.
	if err := s.mergeLegHistory(ctx, c.ID, other.ID); err != nil {
		return err
	}
	if _, err := s.db.ExecContext(ctx, `UPDATE meters SET pair_with = ? WHERE id = ?`, other.ID, c.ID); err != nil {
		return err
	}
	if _, err = s.db.ExecContext(ctx, `UPDATE meters SET enabled = 0 WHERE id = ?`, other.ID); err != nil {
		return err
	}
	return s.forgetPlace(ctx, other.ID) // the second leg is no longer a circuit of its own
}

// mergeLegHistory adds what the second leg recorded into the circuit's minutes, and removes it from the leg: the two clamps are one circuit, so
// their history is too. Energy is added exactly (power times covered seconds, minute by minute); a minute only one of them recorded is copied; the
// highest power of a minute is the two added, an upper bound as everywhere else for two legs, but the highest current is the larger of the two: one breaker carries the same current in both legs, so amps are never added. The leg's own rows are removed so that pairing
// again later cannot add them a second time.
func (s *Store) mergeLegHistory(ctx context.Context, ownerID, legID string) error {
	s.rollMu.Lock() // the hourly rollup of both meters is made again below, and nothing may write minutes meanwhile
	defer s.rollMu.Unlock()
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer tx.Rollback()
	if _, err := tx.ExecContext(ctx, `
INSERT INTO minutes(meter_id, minute, avg_w, max_w, seconds, max_a, avg_a)
SELECT ?, minute, avg_w, max_w, seconds, max_a, avg_a FROM minutes WHERE meter_id = ?
ON CONFLICT(meter_id, minute) DO UPDATE SET
  avg_w   = (avg_w * seconds + excluded.avg_w * excluded.seconds) / max(seconds, excluded.seconds),
  max_w   = max_w + excluded.max_w,
  max_a   = CASE WHEN max_a IS NULL THEN excluded.max_a WHEN excluded.max_a IS NULL THEN max_a ELSE max(max_a, excluded.max_a) END,
  avg_a   = CASE WHEN avg_a IS NULL THEN excluded.avg_a WHEN excluded.avg_a IS NULL THEN avg_a ELSE max(avg_a, excluded.avg_a) END,
  seconds = max(seconds, excluded.seconds)`, ownerID, legID); err != nil {
		return err
	}
	if _, err := tx.ExecContext(ctx, `DELETE FROM minutes WHERE meter_id = ?`, legID); err != nil {
		return err
	}
	rolled := s.rolled.Load()
	for _, id := range []string{ownerID, legID} {
		if err := rebuildMeterRollup(ctx, tx, id, rolled); err != nil {
			return err
		}
	}
	return tx.Commit()
}
