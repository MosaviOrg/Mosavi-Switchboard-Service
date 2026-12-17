package service

import (
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/MosaviOrg/Mosavi-Go-Common/pushstream"
	"github.com/MosaviOrg/Mosavi-Go-Common/shardlease"
	"github.com/MosaviOrg/Mosavi-Switchboard-Service/internal/config"
	"github.com/lxzan/gws"
	"github.com/redis/go-redis/v9"
)

const limitsSender = "9d1f04c2b8a7e65d3c0f9b2a4e8d7c61f5a3b0e9d2c4f6a8b1e3d5c7a9f0b2d4"

// limitsServer runs the full client server (NewSwitchboardClientServer) with the given limits on a throw-away Redis,
// with the call-signal recipient registered as online.
func limitsServer(t *testing.T, limits config.Limits) (url string, rdb *redis.Client) {
	t.Helper()
	addr := startTestRedis(t)
	hub := newTestHub(t, addr)
	hub.Config.Limits = limits
	hub.clientDispatchQueue = make(chan switchboardClientDispatchJob, switchboardClientDispatchQueueCap) // not consumed here
	rdb = redis.NewClient(&redis.Options{Addr: addr})
	t.Cleanup(func() { _ = rdb.Close() })
	bg := context.Background()
	if err := shardlease.EnsureStreams(bg, rdb, pushstream.Prefix, pushstream.Group, pushstream.Shards); err != nil {
		t.Fatal(err)
	}
	rdb.HSet(bg, pushstream.RouteKey(testPushPubkey), "gw-1", "1")
	srv := NewSwitchboardClientServer(hub)
	t.Cleanup(srv.Stop)
	hs := httptest.NewServer(srv)
	t.Cleanup(hs.Close)
	return "ws" + hs.URL[len("http"):], rdb
}

// recipientEntries is the number of push entries written for the call-signal recipient.
func recipientEntries(t *testing.T, rdb *redis.Client) []pushstream.Message {
	t.Helper()
	stream := shardlease.StreamName(pushstream.Prefix, shardlease.ShardOf(testPushPubkey, pushstream.Shards))
	entries, err := rdb.XRange(context.Background(), stream, "-", "+").Result()
	if err != nil {
		t.Fatal(err)
	}
	out := make([]pushstream.Message, 0, len(entries))
	for _, e := range entries {
		m, err := pushstream.Decode(e.Values)
		if err != nil {
			t.Fatal(err)
		}
		out = append(out, m)
	}
	return out
}

type limitsClient struct {
	gws.BuiltinEventHandler
	mu     sync.Mutex
	code   uint16
	closed chan struct{}
	once   sync.Once
}

func (c *limitsClient) OnClose(_ *gws.Conn, err error) {
	var ce *gws.CloseError
	c.mu.Lock()
	if errors.As(err, &ce) {
		c.code = ce.Code
	}
	c.mu.Unlock()
	c.once.Do(func() { close(c.closed) })
}

func dialLimitsClient(t *testing.T, url string) (*gws.Conn, *limitsClient) {
	t.Helper()
	lc := &limitsClient{closed: make(chan struct{})}
	h := http.Header{}
	h.Set("Pubkey", limitsSender)
	h.Set("Device-Id", "22222222-2222-2222-2222-222222222222")
	c, _, err := gws.NewClient(lc, &gws.ClientOption{Addr: url, RequestHeader: h})
	if err != nil {
		t.Fatalf("dial: %v", err)
	}
	go c.ReadLoop()
	t.Cleanup(func() { _ = c.WriteClose(1000, nil) })
	return c, lc
}

func callSignal(ct string) string {
	return `{"category":"call-signal","data":{"recipient_pubkey":"` + testPushPubkey + `","ct":"` + ct + `"}}`
}

// One sender cannot flood another user with call signals: an oversized ciphertext is dropped, and beyond the
// per-sender burst signals are dropped too. Every relayed signal is droppable for the recipient.
func TestCallSignalSizeAndSenderRate(t *testing.T) {
	url, rdb := limitsServer(t, config.Limits{CallSignalRate: 1, CallSignalBurst: 5, CallSignalMaxBytes: 1024})
	c, _ := dialLimitsClient(t, url)

	if err := c.WriteString(callSignal(strings.Repeat("A", 2048))); err != nil {
		t.Fatal(err)
	}
	for i := 0; i < 20; i++ {
		if err := c.WriteString(callSignal("ct")); err != nil {
			t.Fatal(err)
		}
	}
	waitUntil(t, func() bool { return len(recipientEntries(t, rdb)) >= 5 }, "burst of signals not relayed")
	time.Sleep(300 * time.Millisecond)
	got := recipientEntries(t, rdb)
	if len(got) > 6 { // burst 5, at most one more token refilled meanwhile
		t.Fatalf("%d signals relayed, want at most 6 (burst 5 at 1/s)", len(got))
	}
	for _, m := range got {
		if strings.Contains(string(m.Payload), "AAAA") {
			t.Fatal("the oversized signal was relayed")
		}
		if m.Priority != pushstream.PriorityDroppable {
			t.Fatalf("priority %q, want droppable", m.Priority)
		}
	}
}

// A client frame above MaxFrameBytes closes the connection with 1009 before it is read.
func TestClientFrameAboveLimitCloses1009(t *testing.T) {
	url, _ := limitsServer(t, config.Limits{MaxFrameBytes: 1024})
	c, lc := dialLimitsClient(t, url)
	_ = c.WriteString(`{"category":"moments","data":{"pad":"` + strings.Repeat("x", 2048) + `"}}`)
	select {
	case <-lc.closed:
	case <-time.After(3 * time.Second):
		t.Fatal("connection not closed")
	}
	lc.mu.Lock()
	defer lc.mu.Unlock()
	if lc.code != 1009 {
		t.Fatalf("close code %d, want 1009", lc.code)
	}
}

// Above MessageRate the connection is slowed down; the frames are still handled, in order.
func TestClientMessageRateSlowsDown(t *testing.T) {
	url, rdb := limitsServer(t, config.Limits{MessageRate: 20, MessageBurst: 5, CallSignalRate: -1})
	c, _ := dialLimitsClient(t, url)

	start := time.Now()
	for i := 0; i < 15; i++ { // 15 + the final signal: 11 beyond the burst at 20/s ≈ 0.55 s
		if err := c.WriteString(`{"category":"moments","data":{}}`); err != nil {
			t.Fatal(err)
		}
	}
	if err := c.WriteString(callSignal("last")); err != nil {
		t.Fatal(err)
	}
	waitUntil(t, func() bool { return len(recipientEntries(t, rdb)) == 1 }, "the last frame was not handled")
	if d := time.Since(start); d < 400*time.Millisecond {
		t.Fatalf("16 frames handled in %v: the per-connection rate did not apply", d)
	}
}

func TestSenderLimiterKeysAndRefill(t *testing.T) {
	now := time.Unix(1000, 0)
	l := newSenderLimiter(2, 3)
	l.now = func() time.Time { return now }
	for i := 0; i < 3; i++ {
		if !l.allow("a") {
			t.Fatalf("burst token %d refused", i)
		}
	}
	if l.allow("a") {
		t.Fatal("over the burst must be refused")
	}
	if !l.allow("b") {
		t.Fatal("another sender has its own bucket")
	}
	now = now.Add(500 * time.Millisecond) // 2/s → one token
	if !l.allow("a") || l.allow("a") {
		t.Fatal("one token after 0.5 s at 2/s")
	}
	now = now.Add(time.Hour)
	l.allow("c") // triggers pruning of the refilled buckets
	if len(l.buckets) != 1 {
		t.Fatalf("idle buckets not pruned: %d left", len(l.buckets))
	}
	if newSenderLimiter(0, 5) != nil || newSenderLimiter(-1, 5) != nil {
		t.Fatal("rate <= 0 disables the limiter")
	}
}

func TestLimitsDefaults(t *testing.T) {
	l := config.Limits{MaxFrameBytes: 64 << 20}.WithDefaults()
	if l.MaxFrameBytes != config.MaxFrameBytesCap || l.MessageRate != config.DefaultMessageRate ||
		l.CallSignalRate != config.DefaultCallSignalRate || l.CallSignalMaxBytes != config.DefaultCallSignalMaxBytes {
		t.Fatalf("defaults: %+v", l)
	}
	if off := (config.Limits{MessageRate: -1, CallSignalRate: -1}).WithDefaults(); off.MessageRate != -1 || off.CallSignalRate != -1 {
		t.Fatalf("negative rates must stay off: %+v", off)
	}
}
