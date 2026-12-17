package infra

import (
	"context"
	"testing"
	"time"

	"github.com/MosaviOrg/Mosavi-Switchboard-Service/internal/pkg/log"
	"go.uber.org/zap/zapcore"
	"go.uber.org/zap/zaptest/observer"
)

func TestRedisLoggerIsRateLimitedAndSanitised(t *testing.T) {
	core, logs := observer.New(zapcore.DebugLevel)
	t.Cleanup(log.ReplaceCoreForTest(core))
	l := redisLogger{lim: log.NewLimiter(time.Hour)}
	for i := 0; i < 50; i++ {
		l.Printf(context.Background(), "redis: connection pool: failed to dial after 5 attempts: dial tcp %s: connect: connection refused", "10.2.3.4:6379")
	}
	l.Printf(context.Background(), "discarding bad PubSub connection")
	all := logs.All()
	if len(all) != 1 || all[0].Level != zapcore.WarnLevel {
		t.Fatalf("want one WARN, got %v", all)
	}
	if m := all[0].Message; m != "redis: connection pool: failed to dial after 5 attempts: dial tcp <ip>: connect: connection refused suppressed=0" {
		t.Fatalf("message = %q", m)
	}
}
