package service

import (
	"sync"
	"time"
)

// bucket is one token bucket (rate tokens per second, at most burst).
type bucket struct {
	tokens float64
	last   time.Time
}

// take refills b at rate up to burst and takes one token. The result is negative when b had no token left: the
// token is owed, and -result/rate is how long it takes to earn it.
func (b *bucket) take(now time.Time, rate, burst float64) float64 {
	b.tokens += now.Sub(b.last).Seconds() * rate
	if b.tokens > burst {
		b.tokens = burst
	}
	b.last = now
	b.tokens--
	return b.tokens
}

// connLimiter is the per-connection rate limit on client frames ([Limits] MessageRate / MessageBurst). Over the rate
// the connection's read loop waits for the next token, so the client is slowed down (TCP backpressure) and nothing it
// sent is lost; other connections are unaffected. A connection reads one frame at a time, so each wait is at most one
// token interval.
type connLimiter struct {
	mu          sync.Mutex
	rate, burst float64
	b           bucket
	now         func() time.Time
}

// newConnLimiter returns nil (no limit) when rate <= 0.
func newConnLimiter(rate, burst int) *connLimiter {
	if rate <= 0 {
		return nil
	}
	if burst < 1 {
		burst = 1
	}
	l := &connLimiter{rate: float64(rate), burst: float64(burst), now: time.Now}
	l.b = bucket{tokens: l.burst, last: l.now()}
	return l
}

// wait returns how long the caller has to wait before handling the frame (0 = now). A nil limiter never waits.
func (l *connLimiter) wait() time.Duration {
	if l == nil {
		return 0
	}
	l.mu.Lock()
	defer l.mu.Unlock()
	if left := l.b.take(l.now(), l.rate, l.burst); left < 0 {
		return time.Duration(-left / l.rate * float64(time.Second))
	}
	return 0
}

// senderLimiter rate-limits by a key (the sender pubkey) over all of its connections; over the rate allow reports false
// and the caller drops the message ([Limits] CallSignalRate / CallSignalBurst). Buckets that have refilled completely
// are removed, so the map holds only recently active senders.
type senderLimiter struct {
	mu          sync.Mutex
	rate, burst float64
	buckets     map[string]*bucket
	lastPrune   time.Time
	now         func() time.Time
}

// newSenderLimiter returns nil (no limit) when rate <= 0.
func newSenderLimiter(rate, burst int) *senderLimiter {
	if rate <= 0 {
		return nil
	}
	if burst < 1 {
		burst = 1
	}
	return &senderLimiter{rate: float64(rate), burst: float64(burst), buckets: map[string]*bucket{}, now: time.Now}
}

// refillTime is how long an empty bucket takes to fill up; after that an idle bucket is the same as a new one.
func (l *senderLimiter) refillTime() time.Duration {
	return time.Duration(l.burst / l.rate * float64(time.Second))
}

// allow takes one token for key; false = over the rate (nothing is owed). A nil limiter always allows.
func (l *senderLimiter) allow(key string) bool {
	if l == nil {
		return true
	}
	l.mu.Lock()
	defer l.mu.Unlock()
	now := l.now()
	if now.Sub(l.lastPrune) >= l.refillTime() {
		l.pruneLocked(now)
	}
	b, ok := l.buckets[key]
	if !ok {
		b = &bucket{tokens: l.burst, last: now}
		l.buckets[key] = b
	}
	if b.take(now, l.rate, l.burst) < 0 {
		b.tokens++ // refused: the token is not owed
		return false
	}
	return true
}

// pruneLocked drops buckets that are full again and rebuilds the map (a Go map does not shrink after delete).
func (l *senderLimiter) pruneLocked(now time.Time) {
	l.lastPrune = now
	full := l.refillTime()
	kept := make(map[string]*bucket, len(l.buckets)/2)
	for k, b := range l.buckets {
		if now.Sub(b.last) < full {
			kept[k] = b
		}
	}
	l.buckets = kept
}
