package api

import (
	"context"
	"sync"
	"time"
)

// staleCache keeps one answer that is slow to work out (it reads weeks of minutes) and serves it while a new one is worked out behind it, so a page
// never waits for it once there is any answer at all: the first request after a start works it out (or the warm-up at start did), and after that an
// answer that has become old is still given at once while the next one is made. drop forgets it, for when what it was made from changed.
type staleCache[T any] struct {
	mu      sync.Mutex
	val     *T
	at      time.Time
	gen     int // how many times it was dropped: an answer started before a drop is thrown away when it arrives
	running bool
	fill    sync.Mutex // one first answer at a time; the others wait for it instead of working out the same thing
}

// refreshTimeout bounds a refresh made in the background (a request's own context ends with the request).
const refreshTimeout = 3 * time.Minute

func (c *staleCache[T]) get(ctx context.Context, now func() time.Time, fresh time.Duration, compute func(context.Context) (*T, error)) (*T, error) {
	c.mu.Lock()
	if c.val != nil {
		v := c.val
		if now().Sub(c.at) >= fresh && !c.running {
			c.running = true
			gen := c.gen
			go c.refresh(now, compute, gen)
		}
		c.mu.Unlock()
		return v, nil
	}
	c.mu.Unlock()

	c.fill.Lock()
	defer c.fill.Unlock()
	c.mu.Lock()
	if c.val != nil {
		v := c.val
		c.mu.Unlock()
		return v, nil
	}
	gen := c.gen
	c.mu.Unlock()
	v, err := compute(ctx)
	if err != nil {
		return nil, err
	}
	c.mu.Lock()
	if c.gen == gen {
		c.val, c.at = v, now()
	}
	c.mu.Unlock()
	return v, nil
}

func (c *staleCache[T]) refresh(now func() time.Time, compute func(context.Context) (*T, error), gen int) {
	ctx, cancel := context.WithTimeout(context.Background(), refreshTimeout)
	defer cancel()
	v, err := compute(ctx)
	c.mu.Lock()
	defer c.mu.Unlock()
	c.running = false
	if c.gen != gen {
		return
	}
	if err == nil {
		c.val = v
	}
	c.at = now() // a failed refresh waits a full period before the next try, and the old answer keeps being given
}

// drop forgets the answer, so the next request works out a new one.
func (c *staleCache[T]) drop() {
	c.mu.Lock()
	c.val = nil
	c.gen++
	c.mu.Unlock()
}
