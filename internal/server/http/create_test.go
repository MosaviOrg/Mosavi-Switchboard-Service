package http

import (
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/MosaviOrg/Mosavi-Switchboard-Service/internal/config"
	"github.com/MosaviOrg/Mosavi-Switchboard-Service/internal/pkg/log"
	"github.com/gin-gonic/gin"
	"go.uber.org/zap/zapcore"
	"go.uber.org/zap/zaptest/observer"
)

func panicInHandler(*gin.Context) { panic("handler bug") }

func TestHandlerPanicAndAccessLog(t *testing.T) {
	core, logs := observer.New(zapcore.DebugLevel)
	t.Cleanup(log.ReplaceCoreForTest(core))
	cfg := config.Env{}
	cfg.Basic.Env = "test"
	engine := Create(cfg)
	engine.GET("/boom", panicInHandler)
	engine.GET("/fail", func(c *gin.Context) { c.Status(http.StatusServiceUnavailable) })
	engine.GET("/chat-call/ws", func(c *gin.Context) { c.Status(http.StatusInternalServerError) }) // refused handshake

	for _, path := range []string{"/health", "/chat-call/health", "/missing", "/boom", "/fail", "/chat-call/ws"} {
		rec := httptest.NewRecorder()
		engine.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, path+"?q=secret", nil))
		if path == "/boom" && rec.Code != http.StatusInternalServerError {
			t.Fatalf("/boom answered %d", rec.Code)
		}
	}

	panics := logs.FilterMessage("http: handler panic recovered").All()
	if len(panics) != 1 || panics[0].Level != zapcore.ErrorLevel {
		t.Fatalf("panic lines = %v", panics)
	}
	f := panics[0].ContextMap()
	if stack, _ := f["stack"].(string); !strings.Contains(stack, "panicInHandler") || f["path"] != "/boom" {
		t.Fatalf("panic fields = %v", f)
	}

	// health checks are skipped; a panicking request has its ERROR line instead of an access line
	want := map[string]zapcore.Level{"/missing": zapcore.DebugLevel, "/fail": zapcore.InfoLevel, "/chat-call/ws": zapcore.DebugLevel}
	access := logs.FilterMessage("request").All()
	if len(access) != len(want) {
		t.Fatalf("want %d access lines, got %v", len(want), access)
	}
	for _, e := range access {
		path, _ := e.ContextMap()["path"].(string)
		if lvl, ok := want[path]; !ok || e.Level != lvl {
			t.Fatalf("access line %s at %s, want %v", path, e.Level, want)
		}
	}
}
