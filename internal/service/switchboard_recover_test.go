package service

import (
	"errors"
	"net"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/MosaviOrg/Mosavi-Switchboard-Service/internal/config"
	"github.com/MosaviOrg/Mosavi-Switchboard-Service/internal/pkg/log"
	"github.com/lxzan/gws"
	"go.uber.org/zap/zapcore"
	"go.uber.org/zap/zaptest/observer"
)

// observeLogs sends the application log to an observer for the duration of the test.
func observeLogs(t *testing.T) *observer.ObservedLogs {
	t.Helper()
	core, logs := observer.New(zapcore.DebugLevel)
	t.Cleanup(log.ReplaceCoreForTest(core))
	return logs
}

// requirePanicLogged checks that exactly one ERROR line with msg was written, with the stack of the panicking frame.
func requirePanicLogged(t *testing.T, logs *observer.ObservedLogs, msg, frame string) map[string]any {
	t.Helper()
	got := logs.FilterMessage(msg).All()
	if len(got) != 1 {
		t.Fatalf("want 1 %q line, got %d (all: %v)", msg, len(got), logs.All())
	}
	if got[0].Level != zapcore.ErrorLevel {
		t.Fatalf("level = %s, want error", got[0].Level)
	}
	fields := got[0].ContextMap()
	if stack, _ := fields["stack"].(string); !strings.Contains(stack, frame) {
		t.Fatalf("stack does not contain %q: %q", frame, stack)
	}
	return fields
}

// panicHandler echoes text frames and panics on "boom".
type panicHandler struct {
	gws.BuiltinEventHandler
}

func (panicHandler) OnMessage(ws *gws.Conn, m *gws.Message) {
	defer m.Close()
	if m.Data.String() == "boom" {
		panicInMessageCallback()
	}
	_ = ws.WriteMessage(gws.OpcodeText, m.Bytes())
}

func panicInMessageCallback() { panic("handler bug") }

// recoverClient records what a client connection receives and how it ends.
type recoverClient struct {
	gws.BuiltinEventHandler
	msgs    chan string
	closed  chan error
	closeMu sync.Once
}

func newRecoverClient() *recoverClient {
	return &recoverClient{msgs: make(chan string, 8), closed: make(chan error, 1)}
}

func (c *recoverClient) OnMessage(_ *gws.Conn, m *gws.Message) {
	defer m.Close()
	c.msgs <- m.Data.String()
}

func (c *recoverClient) OnClose(_ *gws.Conn, err error) {
	c.closeMu.Do(func() { c.closed <- err })
}

func dialRecover(t *testing.T, url string) (*gws.Conn, *recoverClient) {
	t.Helper()
	tc := newRecoverClient()
	conn, _, err := gws.NewClient(tc, &gws.ClientOption{Addr: url})
	if err != nil {
		t.Fatal(err)
	}
	go conn.ReadLoop()
	t.Cleanup(func() { _ = conn.NetConn().Close() })
	return conn, tc
}

func serveEvent(t *testing.T, ev gws.Event) string {
	t.Helper()
	up := gws.NewUpgrader(ev, &gws.ServerOption{Recovery: gwsRecovery, Logger: gwsLogger{}})
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		ws, err := up.Upgrade(w, r)
		if err != nil {
			return
		}
		go readLoop(ws)
	}))
	t.Cleanup(srv.Close)
	return "ws" + strings.TrimPrefix(srv.URL, "http")
}

func TestCallbackPanicClosesOnlyThatConnection(t *testing.T) {
	logs := observeLogs(t)
	url := serveEvent(t, recoveringEvent{inner: panicHandler{}})

	a, ca := dialRecover(t, url)
	b, cb := dialRecover(t, url)

	if err := a.WriteMessage(gws.OpcodeText, []byte("boom")); err != nil {
		t.Fatal(err)
	}
	select {
	case err := <-ca.closed:
		var ce *gws.CloseError
		if !errors.As(err, &ce) || ce.Code != 1011 {
			t.Fatalf("connection A closed with %v, want close code 1011", err)
		}
	case <-time.After(3 * time.Second):
		t.Fatal("connection A was not closed after the panic")
	}

	// the other connection (and the process) keeps working
	if err := b.WriteMessage(gws.OpcodeText, []byte("still here")); err != nil {
		t.Fatal(err)
	}
	select {
	case m := <-cb.msgs:
		if m != "still here" {
			t.Fatalf("echo = %q", m)
		}
	case <-time.After(3 * time.Second):
		t.Fatal("connection B stopped working after A's panic")
	}

	fields := requirePanicLogged(t, logs, "switchboard: websocket callback panic recovered, closing the connection", "panicInMessageCallback")
	if fields["callback"] != "OnMessage" || fields["panic"] != "handler bug" {
		t.Fatalf("fields = %v", fields)
	}
}

func TestGwsRecoveryKeepsTheProcessAlive(t *testing.T) {
	logs := observeLogs(t)
	// without the wrapper, gws's own Recovery hook (ServerOption.Recovery) catches the panic
	url := serveEvent(t, panicHandler{})
	a, _ := dialRecover(t, url)
	if err := a.WriteMessage(gws.OpcodeText, []byte("boom")); err != nil {
		t.Fatal(err)
	}
	if err := a.WriteMessage(gws.OpcodeText, []byte("after")); err != nil {
		t.Fatal(err)
	}
	deadline := time.Now().Add(3 * time.Second)
	for logs.FilterMessage("switchboard: websocket message callback panic recovered").Len() == 0 {
		if time.Now().After(deadline) {
			t.Fatalf("panic not logged: %v", logs.All())
		}
		time.Sleep(10 * time.Millisecond)
	}
	requirePanicLogged(t, logs, "switchboard: websocket message callback panic recovered", "panicInMessageCallback")
}

// openPanicHandler panics in OnOpen, which gws calls outside its own recovery.
type openPanicHandler struct{ gws.BuiltinEventHandler }

func (openPanicHandler) OnOpen(*gws.Conn) { panicInOpenCallback() }

func panicInOpenCallback() { panic("open bug") }

func TestReadLoopRecoversPanicOutsideTheWrapper(t *testing.T) {
	logs := observeLogs(t)
	url := serveEvent(t, openPanicHandler{})
	_, ca := dialRecover(t, url)
	select {
	case <-ca.closed:
	case <-time.After(3 * time.Second):
		t.Fatal("connection was not closed after the read loop panic")
	}
	requirePanicLogged(t, logs, "switchboard: websocket read loop panic recovered, connection closed", "panicInOpenCallback")
}

func TestWorkerPanicsAreLoggedWithStack(t *testing.T) {
	logs := observeLogs(t)

	// side effect worker: a register job on a handler without a hub panics (nil pointer) and is recovered
	h := &SwitchboardClientHandler{}
	h.safeProcessSideEffect(switchboardClientSideEffectJob{kind: switchboardSideEffectRegister, meta: &SwitchboardClientMeta{Pubkey: strings.Repeat("a", 64)}})
	f := requirePanicLogged(t, logs, "switchboard: side effect panic recovered", "processSideEffect")
	if f["kind"] != switchboardSideEffectRegister || f["pubkey"] != "aaaa...aaaa" {
		t.Fatalf("fields = %v", f)
	}

	// presence worker: dispatching on a handler without a hub panics and is recovered
	h2 := &SwitchboardClientHandler{lastPresenceSent: map[string]time.Time{}, pendingOffline: map[string]*time.Timer{}}
	h2.safeDispatchPresence(&SwitchboardClientMeta{Pubkey: strings.Repeat("b", 64), DeviceID: "dev"}, switchboardPresenceOnline)
	requirePanicLogged(t, logs, "switchboard: presence dispatch panic recovered", "emitPresenceIfAllowed")

	// client dispatch worker
	var hub *SwitchboardHub
	hub.safeDispatchClientMessageNow(switchboardClientDispatchJob{category: "moments"})
	f = requirePanicLogged(t, logs, "switchboard hub: client dispatch panic recovered", "dispatchClientMessageNow")
	if f["category"] != "moments" {
		t.Fatalf("fields = %v", f)
	}
}

func TestCloseReason(t *testing.T) {
	if got := closeReason(&gws.CloseError{Code: 1001, Reason: []byte("client text")}); got != "close code=1001" {
		t.Fatalf("close frame: %q", got)
	}
	op := &net.OpError{Op: "read", Net: "tcp", Addr: &net.TCPAddr{IP: net.ParseIP("198.51.100.7"), Port: 4000}, Err: errors.New("i/o timeout")}
	if got := closeReason(op); got != "read tcp: i/o timeout" {
		t.Fatalf("net error: %q", got)
	}
	if closeReason(nil) != "" {
		t.Fatal("nil")
	}
}

func TestClientErrorsAreDebugAndCounted(t *testing.T) {
	logs := observeLogs(t)
	hub := &SwitchboardHub{Broadcaster: NewBroadcaster(config.Env{}, nil), Config: config.Env{}}
	srv := NewSwitchboardClientServer(hub)
	t.Cleanup(srv.Stop)
	ts := httptest.NewServer(srv)
	t.Cleanup(ts.Close)

	// missing Pubkey / Device-Id headers: refused handshake
	if _, _, err := gws.NewClient(newRecoverClient(), &gws.ClientOption{Addr: "ws" + strings.TrimPrefix(ts.URL, "http")}); err == nil {
		t.Fatal("handshake without headers was accepted")
	}
	if n := hub.upgradeFailed.Load(); n != 1 {
		t.Fatalf("upgrade_failed = %d, want 1", n)
	}
	for _, e := range logs.All() {
		if e.Level > zapcore.DebugLevel {
			t.Fatalf("client error logged above DEBUG: %s %q", e.Level, e.Message)
		}
	}

	// a frame without category / data is counted and logged at DEBUG only
	hdr := http.Header{}
	hdr.Set("Pubkey", strings.Repeat("c", 64))
	hdr.Set("Device-Id", "0b7c4f3e-8a51-4d9e-9a54-2f1b6f0e2c11")
	conn, _, err := gws.NewClient(newRecoverClient(), &gws.ClientOption{Addr: "ws" + strings.TrimPrefix(ts.URL, "http"), RequestHeader: hdr})
	if err != nil {
		t.Fatal(err)
	}
	go conn.ReadLoop()
	t.Cleanup(func() { _ = conn.NetConn().Close() })
	if err := conn.WriteMessage(gws.OpcodeText, []byte(`{"category":""}`)); err != nil {
		t.Fatal(err)
	}
	deadline := time.Now().Add(3 * time.Second)
	for hub.clientFramesInvalid.Load() == 0 {
		if time.Now().After(deadline) {
			t.Fatal("invalid frame not counted")
		}
		time.Sleep(10 * time.Millisecond)
	}
	for _, e := range logs.All() {
		if e.Level > zapcore.InfoLevel {
			t.Fatalf("client error logged above INFO: %s %q", e.Level, e.Message)
		}
	}
}
