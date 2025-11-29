package main

import (
	"context"
	"fmt"
	"log"
	"sync"
	"time"
)

type RateLimiter interface {
	Allow(ctx context.Context) error
	Wait(ctx context.Context) error
}

type TokenBucket struct {
	Mu             sync.Mutex
	Tokens         int
	Capacity       int
	RefillRate     int
	Ticker         *time.Ticker
	TickerInterval time.Duration
}

// Allow checks if there are buckets avaiable and returns error if
func (tb *TokenBucket) Allow(ctx context.Context) error {
	select {
	case <-ctx.Done():
		return fmt.Errorf("context was cancelled - %v", ctx.Err())
	default:
		tb.Mu.Lock()
		if tb.Tokens > 0 {
			// we allow request to pass - return nil
			// decrement number of tokens
			tb.Tokens--
			return nil
		}
		tb.Mu.Unlock()
	}

	return fmt.Errorf("no tokens available")
}

// Wait blocks will bucket has tokens
func (tb *TokenBucket) Wait(ctx context.Context) error {
	for {
		select {
		case <-ctx.Done():
			return fmt.Errorf("context was cancelled - %v", ctx.Err())
		default:
			tb.Mu.Lock()
			if tb.Tokens > 0 {
				tb.Tokens--
				return nil
			}
			tb.Mu.Unlock()

			// need to sleep to not smash token bucket with checks
			// this time could be tweaked
			time.Sleep(50 * time.Millisecond)
		}
	}
}

func (tb *TokenBucket) refillTokens(ctx context.Context) {
	for {
		select {
		case <-ctx.Done():
			log.Printf("context canceled, exit refiller")
			tb.Ticker.Stop()
			return
		case <-tb.Ticker.C:
			tb.Mu.Lock()
			tb.Tokens += tb.RefillRate

			// prevent overflow
			if tb.Tokens > tb.Capacity {
				tb.Tokens = tb.Capacity
			}
			tb.Mu.Unlock()
		}
	}
}

func NewTokenBucket(ctx context.Context, capacity int, refillRate int, interval time.Duration) *TokenBucket {
	tb := &TokenBucket{
		Mu:             sync.Mutex{},
		Tokens:         capacity,
		Capacity:       capacity,
		RefillRate:     refillRate,
		TickerInterval: interval,
		Ticker:         time.NewTicker(interval),
	}

	// kick off refiller
	go tb.refillTokens(ctx)

	return tb
}
