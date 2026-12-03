package wsapi

import (
	"math"
	"sync"
	"time"
)

// rateLimiter is a per-key token bucket. In v1 it lives in process; phase 2
// moves the counters to Redis so limits survive reconnects across gateways.
type rateLimiter struct {
	mu      sync.Mutex
	rate    float64
	burst   float64
	now     func() time.Time
	buckets map[string]*bucket
	sweepAt time.Time
}

type bucket struct {
	tokens float64
	last   time.Time
}

func newRateLimiter(perSecond, burst float64, now func() time.Time) *rateLimiter {
	if perSecond <= 0 {
		perSecond = 20
	}
	if burst <= 0 {
		burst = 50
	}
	if now == nil {
		now = time.Now
	}
	return &rateLimiter{
		rate:    perSecond,
		burst:   burst,
		now:     now,
		buckets: make(map[string]*bucket),
		sweepAt: now().Add(time.Minute),
	}
}

func (l *rateLimiter) allow(key string) bool {
	l.mu.Lock()
	defer l.mu.Unlock()

	now := l.now()
	b := l.buckets[key]
	if b == nil {
		b = &bucket{tokens: l.burst, last: now}
		l.buckets[key] = b
	}
	if elapsed := now.Sub(b.last).Seconds(); elapsed > 0 {
		b.tokens = math.Min(l.burst, b.tokens+elapsed*l.rate)
	}
	b.last = now

	if now.After(l.sweepAt) {
		l.sweep(now)
	}
	if b.tokens < 1 {
		return false
	}
	b.tokens--
	return true
}

// sweep bounds memory for devices that never come back.
func (l *rateLimiter) sweep(now time.Time) {
	for k, b := range l.buckets {
		if now.Sub(b.last) > 10*time.Minute {
			delete(l.buckets, k)
		}
	}
	l.sweepAt = now.Add(time.Minute)
}
