package api

import (
	"context"
	"sync"
)

// readParallel is how many history reads one request runs at once: the store keeps four read connections, and a request that took them all would
// make every other page wait.
const readParallel = 3

// parallelDo runs f for 0..n-1, a few at a time, and returns the first error (the rest are not started once there is one). Each call must write only
// to its own place in a slice the caller made, so the results come out in the order of i whatever the order they finish in.
func parallelDo(ctx context.Context, n int, f func(ctx context.Context, i int) error) error {
	if n == 0 {
		return nil
	}
	inner, cancel := context.WithCancel(ctx)
	defer cancel()
	var (
		wg    sync.WaitGroup
		once  sync.Once
		first error
		slots = make(chan struct{}, readParallel)
	)
	for i := 0; i < n; i++ {
		slots <- struct{}{}
		if inner.Err() != nil {
			<-slots
			break
		}
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			defer func() { <-slots }()
			if err := f(inner, i); err != nil {
				once.Do(func() { first = err; cancel() })
			}
		}(i)
	}
	wg.Wait()
	if first != nil {
		return first
	}
	return ctx.Err()
}
