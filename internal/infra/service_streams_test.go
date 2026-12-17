package infra

import (
	"context"
	"fmt"
	"net"
	"os/exec"
	"testing"
	"time"

	"github.com/MosaviOrg/Mosavi-Go-Common/svcstream"
	"github.com/redis/go-redis/v9"
)

// Direction A through svcstream: client messages go to the registered service stream; presence events are deduplicated by service (two categories of one service give one entry);
// a category without a registration is an error and is counted.
func TestDirectionAViaSvcstream(t *testing.T) {
	rdb := startTestRedis(t)
	ctx := context.Background()
	for svc, cats := range map[string][]string{"group-chat": {"group-chat"}, "chat-call": {"chat-call", "channel-call"}} {
		if err := rdb.XGroupCreateMkStream(ctx, svcstream.StreamKey(svc), svcstream.Group, "$").Err(); err != nil {
			t.Fatal(err)
		}
		for _, cat := range cats {
			rdb.HSet(ctx, svcstream.RoutesKey, cat, svc)
		}
	}
	s := NewServiceStreams(&Redis{Client: rdb})

	if err := s.SendToService(ctx, "group-chat", []byte(`{"type":"client_message"}`)); err != nil {
		t.Fatal(err)
	}
	if err := s.SendPresenceToAll(ctx, []byte(`{"type":"presence"}`), ""); err != nil {
		t.Fatal(err)
	}
	if n := rdb.XLen(ctx, svcstream.StreamKey("group-chat")).Val(); n != 2 {
		t.Fatalf("group-chat stream len = %d, want client message + presence", n)
	}
	if n := rdb.XLen(ctx, svcstream.StreamKey("chat-call")).Val(); n != 1 {
		t.Fatalf("chat-call stream len = %d, want one presence for two categories", n)
	}
	if err := s.SendToService(ctx, "channel-chat", []byte(`{}`)); err == nil || s.NoService.Load() != 1 {
		t.Fatalf("unrouted category: err=%v no_service=%d", err, s.NoService.Load())
	}
	if got := s.StreamSendTotal.Load(); got != 3 {
		t.Fatalf("stream sends = %d, want 3", got)
	}
}

// startTestRedis starts a throw-away redis-server; skips the test when there is none on this machine.
func startTestRedis(t *testing.T) *redis.Client {
	t.Helper()
	path, err := exec.LookPath("redis-server")
	if err != nil {
		t.Skip("redis-server not found")
	}
	l, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	port := l.Addr().(*net.TCPAddr).Port
	l.Close()
	cmd := exec.Command(path, "--port", fmt.Sprint(port), "--save", "", "--appendonly", "no")
	if err := cmd.Start(); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = cmd.Process.Kill(); _ = cmd.Wait() })
	c := redis.NewClient(&redis.Options{Addr: fmt.Sprintf("127.0.0.1:%d", port)})
	t.Cleanup(func() { _ = c.Close() })
	for deadline := time.Now().Add(5 * time.Second); c.Ping(context.Background()).Err() != nil; {
		if time.Now().After(deadline) {
			t.Fatal("redis-server did not start")
		}
		time.Sleep(20 * time.Millisecond)
	}
	return c
}
