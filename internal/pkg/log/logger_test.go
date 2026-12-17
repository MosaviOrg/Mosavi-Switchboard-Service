package log

import (
	"bytes"
	"encoding/json"
	stdlog "log"
	"log/slog"
	"strings"
	"testing"
	"time"

	"go.uber.org/zap/zapcore"
)

// capture configures the logger to write into a buffer and restores the previous logger after the test.
func capture(t *testing.T, o Options) (*bytes.Buffer, error) {
	t.Helper()
	prev := current.Load()
	t.Cleanup(func() { current.Store(prev) })
	var buf bytes.Buffer
	err := configure(zapcore.AddSync(&buf), o)
	return &buf, err
}

func lines(t *testing.T, buf *bytes.Buffer) []map[string]any {
	t.Helper()
	var out []map[string]any
	for _, l := range strings.Split(strings.TrimSpace(buf.String()), "\n") {
		if l == "" {
			continue
		}
		var m map[string]any
		if err := json.Unmarshal([]byte(l), &m); err != nil {
			t.Fatalf("not a JSON line: %q (%v)", l, err)
		}
		out = append(out, m)
	}
	return out
}

func TestConfigureReleaseDefaultsToJSONInfo(t *testing.T) {
	buf, err := capture(t, Options{Env: "release"})
	if err != nil {
		t.Fatal(err)
	}
	Debugf("debug line %d", 1)
	Infof("info line %d", 2)
	Warnf("warn line")
	Errorf("error line")
	got := lines(t, buf)
	if len(got) != 3 {
		t.Fatalf("want 3 lines (no DEBUG at the default level), got %d: %s", len(got), buf)
	}
	if got[0]["level"] != "info" || got[0]["msg"] != "info line 2" {
		t.Fatalf("first line = %v", got[0])
	}
	if _, ok := got[1]["stacktrace"]; ok {
		t.Fatalf("WARN must not carry a stack trace: %v", got[1])
	}
	if st, _ := got[2]["stacktrace"].(string); st == "" {
		t.Fatalf("ERROR must carry a stack trace: %v", got[2])
	}
	if c, _ := got[0]["caller"].(string); !strings.Contains(c, "logger_test.go") {
		t.Fatalf("caller = %q, want the calling file", c)
	}
	if lvl, format := Effective(); lvl != "info" || format != "json" {
		t.Fatalf("Effective() = %s %s", lvl, format)
	}
}

func TestConfigureLevelAndFormat(t *testing.T) {
	cases := []struct {
		o          Options
		wantLevel  string
		wantFormat string
		wantErr    bool
	}{
		{Options{Env: "debug"}, "debug", "console", false},
		{Options{Env: "test"}, "info", "console", false},
		{Options{Env: "release", Level: "WARN"}, "warn", "json", false},
		{Options{Env: "release", Level: "warning"}, "warn", "json", false},
		{Options{Env: "release", Level: "error", Format: "console"}, "error", "console", false},
		{Options{Env: "debug", Level: "info", Format: "json"}, "info", "json", false},
		{Options{Env: "release", Level: "verbose"}, "info", "json", true},
		{Options{Env: "release", Format: "xml"}, "info", "json", true},
	}
	for _, c := range cases {
		_, err := capture(t, c.o)
		if (err != nil) != c.wantErr {
			t.Errorf("%+v: err = %v, want error %v", c.o, err, c.wantErr)
		}
		if lvl, format := Effective(); lvl != c.wantLevel || format != c.wantFormat {
			t.Errorf("%+v: got %s/%s, want %s/%s", c.o, lvl, format, c.wantLevel, c.wantFormat)
		}
	}
}

func TestRecoveredPanicLogsOneStack(t *testing.T) {
	buf, _ := capture(t, Options{Env: "release"})
	func() {
		defer func() {
			if r := recover(); r != nil {
				RecoveredPanic("worker panic recovered", r, "kind", "test")
			}
		}()
		panicInHelper()
	}()
	got := lines(t, buf)
	if len(got) != 1 {
		t.Fatalf("want 1 line, got %s", buf)
	}
	l := got[0]
	if l["level"] != "error" || l["kind"] != "test" || l["panic"] != "boom from helper" {
		t.Fatalf("line = %v", l)
	}
	stack, _ := l["stack"].(string)
	if !strings.Contains(stack, "panicInHelper") {
		t.Fatalf("stack does not contain the panicking frame: %q", stack)
	}
	if _, ok := l["stacktrace"]; ok {
		t.Fatal("the automatic stack trace must not be added a second time")
	}
}

func panicInHelper() { panic("boom from helper") }

func TestLimiter(t *testing.T) {
	l := NewLimiter(10 * time.Second)
	t0 := time.Unix(1000, 0)
	if ok, n := l.allowAt(t0); !ok || n != 0 {
		t.Fatalf("first call: %v %d", ok, n)
	}
	for i := 1; i <= 3; i++ {
		if ok, _ := l.allowAt(t0.Add(time.Duration(i) * time.Second)); ok {
			t.Fatalf("call %d inside the interval was let through", i)
		}
	}
	if ok, n := l.allowAt(t0.Add(11 * time.Second)); !ok || n != 3 {
		t.Fatalf("after the interval: ok=%v suppressed=%d, want true 3", ok, n)
	}
	if ok, n := l.allowAt(t0.Add(22 * time.Second)); !ok || n != 0 {
		t.Fatalf("next interval: ok=%v suppressed=%d, want true 0", ok, n)
	}
	if ok, _ := NewLimiter(0).allowAt(t0); !ok {
		t.Fatal("every <= 0 must let every call through")
	}
}

func TestLimiterHelpersAppendSuppressed(t *testing.T) {
	buf, _ := capture(t, Options{Env: "release"})
	l := NewLimiter(time.Hour)
	for i := 0; i < 5; i++ {
		l.Warnf("redis down op=%s", "register")
	}
	got := lines(t, buf)
	if len(got) != 1 || got[0]["msg"] != "redis down op=register suppressed=0" || got[0]["level"] != "warn" {
		t.Fatalf("got %v", got)
	}
	if c, _ := got[0]["caller"].(string); !strings.Contains(c, "logger_test.go") {
		t.Fatalf("caller = %q, want the calling file", c)
	}
}

func TestSlogAndStdLogFollowTheLevel(t *testing.T) {
	buf, _ := capture(t, Options{Env: "release", Level: "warn"})
	slog.Info("library info")
	slog.Warn("library warn", "shard", 3, "err", errString("dial tcp 10.0.0.7:6379: connection refused"))
	stdlog.Printf("std log line from 10.0.0.8:1234")
	got := lines(t, buf)
	if len(got) != 1 {
		t.Fatalf("at warn only the slog WARN line is written, got %s", buf)
	}
	l := got[0]
	if l["level"] != "warn" || l["msg"] != "library warn" || l["shard"] != float64(3) {
		t.Fatalf("line = %v", l)
	}
	if e, _ := l["err"].(string); strings.Contains(e, "10.0.0.7") {
		t.Fatalf("address not removed from the error: %q", e)
	}

	buf2, _ := capture(t, Options{Env: "release"})
	stdlog.Printf("std log line from 10.0.0.8:1234")
	got = lines(t, buf2)
	if len(got) != 1 || got[0]["level"] != "info" {
		t.Fatalf("std log at info: %s", buf2)
	}
	if m, _ := got[0]["msg"].(string); strings.Contains(m, "10.0.0.8") {
		t.Fatalf("address not removed from the std log line: %q", m)
	}
}

type errString string

func (e errString) Error() string { return string(e) }
