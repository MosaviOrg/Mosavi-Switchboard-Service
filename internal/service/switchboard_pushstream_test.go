package service

import (
	"context"
	"encoding/json"
	"net"
	"net/http"
	"net/http/httptest"
	"os/exec"
	"strings"
	"testing"
	"time"

	"github.com/MosaviOrg/Mosavi-Go-Common/pushstream"
	"github.com/MosaviOrg/Mosavi-Go-Common/shardlease"
	"github.com/MosaviOrg/Mosavi-Switchboard-Service/internal/config"
	"github.com/MosaviOrg/Mosavi-Switchboard-Service/internal/infra"
	"github.com/lxzan/gws"
	"github.com/redis/go-redis/v9"
)

const (
	testPushPubkey = "0569bfc7a103ede7a44b78d4c97f7d6d4cb1a809c42b9929468bbed1fac71282"
	testDeviceA    = "11111111-1111-1111-1111-111111111111"
	testDeviceB    = "22222222-2222-2222-2222-222222222222"
	testClientUA   = "Version/0.0.1 Build/1 OS/android"
)

// Direct-client holder: only direct connections (without the gateway marker) are registered and receive forwards; connections via the gateway are delivered by the gateway, Switchboard does not touch them.
func TestPushHolderDeliversToDirectClientsOnly(t *testing.T) {
	addr := startTestRedis(t)
	hub := newTestHub(t, addr)
	ctx, cancel := context.WithCancel(context.Background())
	hub.startPushStream(ctx)
	defer func() { cancel(); hub.stopPushStream() }()
	url := serveTestClients(t, hub)

	direct := dialTestClient(t, url, testDeviceA, "")
	viaGW := dialTestClient(t, url, testDeviceB, switchboardViaGateway)
	rdb := redis.NewClient(&redis.Options{Addr: addr})
	defer rdb.Close()
	bg := context.Background()
	routeHas := func() bool { return rdb.HExists(bg, pushstream.RouteKey(testPushPubkey), hub.pushHolderName()).Val() }
	waitUntil(t, func() bool {
		return routeHas() && hub.directConns.Load() == 1 &&
			rdb.PubSubNumSub(bg, pushstream.ForwardChannel(hub.pushHolderName())).Val()[pushstream.ForwardChannel(hub.pushHolderName())] == 1
	}, "direct client registered and holder subscribed")

	forward := func(values map[string]any) {
		t.Helper()
		b, err := pushstream.EncodeForward("1700000000000-0", values)
		if err != nil {
			t.Fatal(err)
		}
		rdb.Publish(bg, pushstream.ForwardChannel(hub.pushHolderName()), b)
	}
	forward(map[string]any{"target_pubkey": testPushPubkey, "payload": `{"n":1}`})
	direct.expect(t, `{"n":1}`)
	// Device filter as in the gateway: a push targeted at another device is not delivered. The direct client reports an
	// old version (testClientUA) and still receives the frame as is: the version plays no part in delivery.
	forward(map[string]any{"target_pubkey": testPushPubkey, "payload": `{"n":2}`, "device_id": testDeviceB + "_2026-10-15T09:00:00Z"})
	forward(map[string]any{"target_pubkey": testPushPubkey, "payload": `{"n":3}`})
	direct.expect(t, `{"n":3}`)
	viaGW.expectNothing(t)

	direct.close()
	waitUntil(t, func() bool { return !routeHas() && hub.directConns.Load() == 0 }, "unregistered after the direct client left")
}

// Call signals: call-signal is written to the shard stream (droppable, with device), and the frame equals what Switchboard delivers.
// Droppable: a signal comes from another client, so it must never close the recipient's connection when its queue is full.
func TestCallSignalViaStream(t *testing.T) {
	addr := startTestRedis(t)
	hub := newTestHub(t, addr)
	rdb := redis.NewClient(&redis.Options{Addr: addr})
	defer rdb.Close()
	bg := context.Background()
	if err := shardlease.EnsureStreams(bg, rdb, pushstream.Prefix, pushstream.Group, pushstream.Shards); err != nil {
		t.Fatal(err)
	}
	rdb.HSet(bg, pushstream.RouteKey(testPushPubkey), "gw-1", "1")
	sender := strings.Repeat("a", 64)
	hub.RouteOpaqueToClient(sender, testPushPubkey, testDeviceA, json.RawMessage(`"nip44-ct"`))

	stream := shardlease.StreamName(pushstream.Prefix, shardlease.ShardOf(testPushPubkey, pushstream.Shards))
	entries, err := rdb.XRange(bg, stream, "-", "+").Result()
	if err != nil || len(entries) != 1 {
		t.Fatalf("XRANGE %s = %d entries, %v; want 1", stream, len(entries), err)
	}
	m, err := pushstream.Decode(entries[0].Values)
	if err != nil {
		t.Fatal(err)
	}
	want := `{"category":"call-signal","data":{"from":"` + sender + `","ct":"nip44-ct"}}`
	if string(m.Payload) != want || m.Priority != pushstream.PriorityDroppable || m.DeviceID != testDeviceA {
		t.Fatalf("entry = %+v, want payload %s, droppable, device %s", m, want, testDeviceA)
	}
}

func newTestHub(t *testing.T, redisAddr string) *SwitchboardHub {
	t.Helper()
	cfg := config.Env{}
	client := redis.NewClient(&redis.Options{Addr: redisAddr})
	t.Cleanup(func() { _ = client.Close() })
	return &SwitchboardHub{Broadcaster: NewBroadcaster(cfg, nil), Redis: &infra.Redis{Client: client}, Config: cfg, InstanceID: "test-1"}
}

// serveTestClients starts a minimal Switchboard client endpoint that only does the handshake and adds/removes connections in the Broadcaster (not the whole SwitchboardClientServer).
func serveTestClients(t *testing.T, hub *SwitchboardHub) string {
	t.Helper()
	up := gws.NewUpgrader(&testClientHandler{hub: hub}, &gws.ServerOption{Authorize: switchboardClientAuthorize})
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		ws, err := up.Upgrade(w, r)
		if err != nil {
			return
		}
		go ws.ReadLoop()
	}))
	t.Cleanup(srv.Close)
	return "ws" + srv.URL[len("http"):]
}

type testClientHandler struct {
	gws.BuiltinEventHandler
	hub *SwitchboardHub
}

func (h *testClientHandler) OnOpen(ws *gws.Conn) {
	if meta, ok := switchboardClientMeta(ws); ok {
		h.hub.AddClient(meta, ws)
	}
}

func (h *testClientHandler) OnClose(ws *gws.Conn, _ error) {
	if meta, ok := switchboardClientMeta(ws); ok {
		h.hub.RemoveClient(meta)
	}
}

type testClient struct {
	gws.BuiltinEventHandler
	conn   *gws.Conn
	frames chan string
}

func (c *testClient) OnMessage(_ *gws.Conn, m *gws.Message) {
	c.frames <- string(m.Bytes())
	m.Close()
}

func (c *testClient) expect(t *testing.T, want string) {
	t.Helper()
	select {
	case got := <-c.frames:
		if got != want {
			t.Fatalf("got frame %s, want %s", got, want)
		}
	case <-time.After(3 * time.Second):
		t.Fatalf("timeout waiting for %s", want)
	}
}

func (c *testClient) expectNothing(t *testing.T) {
	t.Helper()
	select {
	case got := <-c.frames:
		t.Fatalf("unexpected frame %s", got)
	case <-time.After(300 * time.Millisecond):
	}
}

func (c *testClient) close() { _ = c.conn.WriteClose(1000, nil) }

func dialTestClient(t *testing.T, url, device, via string) *testClient {
	t.Helper()
	tc := &testClient{frames: make(chan string, 16)}
	h := http.Header{}
	h.Set("Pubkey", testPushPubkey)
	h.Set("Device-Id", device)
	h.Set("User-Agent", testClientUA)
	if via != "" {
		h.Set(switchboardViaHeader, via)
	}
	c, _, err := gws.NewClient(tc, &gws.ClientOption{Addr: url, RequestHeader: h})
	if err != nil {
		t.Fatalf("dial: %v", err)
	}
	tc.conn = c
	go c.ReadLoop()
	t.Cleanup(tc.close)
	return tc
}

func waitUntil(t *testing.T, cond func() bool, what string) {
	t.Helper()
	for deadline := time.Now().Add(5 * time.Second); !cond(); time.Sleep(20 * time.Millisecond) {
		if time.Now().After(deadline) {
			t.Fatalf("timeout: %s", what)
		}
	}
}

// startTestRedis starts a throw-away redis-server; skips the test when there is none on this machine.
func startTestRedis(t *testing.T) string {
	t.Helper()
	path, err := exec.LookPath("redis-server")
	if err != nil {
		t.Skip("redis-server not found")
	}
	l, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	addr := l.Addr().String()
	l.Close()
	cmd := exec.Command(path, "--port", addr[strings.LastIndex(addr, ":")+1:], "--save", "", "--appendonly", "no")
	if err := cmd.Start(); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = cmd.Process.Kill(); _ = cmd.Wait() })
	c := redis.NewClient(&redis.Options{Addr: addr})
	defer c.Close()
	waitUntil(t, func() bool { return c.Ping(context.Background()).Err() == nil }, "redis-server did not start")
	return addr
}
