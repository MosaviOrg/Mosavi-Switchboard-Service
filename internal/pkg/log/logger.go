// Package log is the logger of Switchboard: zap behind printf-style helpers.
//
// Until Configure runs (right after the configuration is read) lines go to stderr as JSON at INFO and above.
// Configure applies the configured level ([Basic] LogLevel or LOG_LEVEL) and format (JSON in release, console in
// debug / test, or [Basic] LogFormat / LOG_FORMAT). Stack traces are attached to ERROR lines only; RecoveredPanic adds
// the stack of a recovered panic. Configure also routes log/slog and the standard log package through this logger, so
// libraries that write there (Go-Common, gws) follow the same level and format.
//
// What may be logged: see package logmask (no message content, keys, tokens, IP addresses or full public keys).
package log

import (
	"fmt"
	"log/slog"
	"os"
	"runtime/debug"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/MosaviOrg/Mosavi-Switchboard-Service/internal/pkg/logmask"
	"go.uber.org/zap"
	"go.uber.org/zap/zapcore"
)

// Options selects the level and the format of the log output.
type Options struct {
	Env    string // [Basic] Env: "debug" makes DEBUG and console the defaults
	Level  string // debug | info | warn | error; "" = info ("debug" when Env is debug)
	Format string // json | console; "" = json (console when Env is debug or test)
}

type state struct {
	base   *zap.Logger        // caller = the code that called zap directly (fx, slog bridge)
	sugar  *zap.SugaredLogger // caller skip 1: the package-level helpers and the Limiter methods below
	panics *zap.SugaredLogger // like sugar, without the automatic stack trace (RecoveredPanic adds its own)
	level  zapcore.Level
	format string
}

var current atomic.Pointer[state]

func init() {
	// Not the configured logger yet: JSON, INFO and above, until Configure.
	current.Store(newState(zapcore.Lock(os.Stderr), zapcore.InfoLevel, "json"))
}

func newState(w zapcore.WriteSyncer, level zapcore.Level, format string) *state {
	enc := zapcore.EncoderConfig{
		TimeKey:        "ts",
		LevelKey:       "level",
		NameKey:        "logger",
		CallerKey:      "caller",
		MessageKey:     "msg",
		StacktraceKey:  "stacktrace",
		LineEnding:     zapcore.DefaultLineEnding,
		EncodeLevel:    zapcore.LowercaseLevelEncoder,
		EncodeTime:     zapcore.ISO8601TimeEncoder,
		EncodeDuration: zapcore.StringDurationEncoder,
		EncodeCaller:   zapcore.ShortCallerEncoder,
	}
	var encoder zapcore.Encoder
	if format == "console" {
		enc.EncodeLevel = zapcore.CapitalLevelEncoder
		enc.EncodeTime = zapcore.TimeEncoderOfLayout("2006-01-02 15:04:05.000")
		encoder = zapcore.NewConsoleEncoder(enc)
	} else {
		encoder = zapcore.NewJSONEncoder(enc)
	}
	return stateFromCore(zapcore.NewCore(encoder, w, level), level, format)
}

func stateFromCore(core zapcore.Core, level zapcore.Level, format string) *state {
	base := zap.New(core, zap.AddCaller(), zap.AddStacktrace(zapcore.ErrorLevel), zap.ErrorOutput(zapcore.Lock(os.Stderr)))
	sugar := base.WithOptions(zap.AddCallerSkip(1)).Sugar()
	return &state{
		base:   base,
		sugar:  sugar,
		panics: sugar.WithOptions(zap.AddStacktrace(zap.LevelEnablerFunc(func(zapcore.Level) bool { return false }))),
		level:  level,
		format: format,
	}
}

// Configure applies the configured level and format and routes log/slog and the standard log package through this
// logger. An invalid level or format is replaced by its default and reported in the returned error (the logger is
// configured either way).
func Configure(o Options) error {
	return configure(zapcore.Lock(os.Stderr), o)
}

func configure(w zapcore.WriteSyncer, o Options) error {
	level, format, err := resolve(o)
	current.Store(newState(w, level, format))
	routeSlog()
	return err
}

func resolve(o Options) (zapcore.Level, string, error) {
	env := strings.ToLower(strings.TrimSpace(o.Env))
	var errs []string

	level := zapcore.InfoLevel
	if env == "debug" {
		level = zapcore.DebugLevel
	}
	switch v := strings.ToLower(strings.TrimSpace(o.Level)); v {
	case "":
	case "debug":
		level = zapcore.DebugLevel
	case "info":
		level = zapcore.InfoLevel
	case "warn", "warning":
		level = zapcore.WarnLevel
	case "error":
		level = zapcore.ErrorLevel
	default:
		errs = append(errs, fmt.Sprintf("log level %q is not debug, info, warn or error; using %s", v, level))
	}

	format := "json"
	if env == "debug" || env == "test" {
		format = "console"
	}
	switch v := strings.ToLower(strings.TrimSpace(o.Format)); v {
	case "":
	case "json", "console":
		format = v
	default:
		errs = append(errs, fmt.Sprintf("log format %q is not json or console; using %s", v, format))
	}
	if len(errs) > 0 {
		return level, format, fmt.Errorf("%s", strings.Join(errs, "; "))
	}
	return level, format, nil
}

// Effective returns the level and the format in use.
func Effective() (level, format string) {
	s := current.Load()
	return s.level.String(), s.format
}

// Zap returns the underlying logger (for libraries that take a *zap.Logger, such as the fx event logger).
func Zap() *zap.Logger { return current.Load().base }

// ReplaceCoreForTest makes every helper write to core (e.g. a zaptest observer) and returns a function that restores
// the previous logger. For tests only.
func ReplaceCoreForTest(core zapcore.Core) (restore func()) {
	prev := current.Load()
	current.Store(stateFromCore(core, zapcore.DebugLevel, "test"))
	return func() { current.Store(prev) }
}

func Fatalf(template string, args ...interface{}) { current.Load().sugar.Fatalf(template, args...) }
func Fatal(args ...interface{})                   { current.Load().sugar.Fatal(args...) }
func Error(args ...interface{})                   { current.Load().sugar.Error(args...) }
func Errorf(template string, args ...interface{}) { current.Load().sugar.Errorf(template, args...) }
func Warnf(template string, args ...interface{})  { current.Load().sugar.Warnf(template, args...) }
func Warn(args ...interface{})                    { current.Load().sugar.Warn(args...) }
func Debugf(template string, args ...interface{}) { current.Load().sugar.Debugf(template, args...) }
func Debug(args ...interface{})                   { current.Load().sugar.Debug(args...) }
func Infof(template string, args ...interface{})  { current.Load().sugar.Infof(template, args...) }
func Info(args ...interface{})                    { current.Load().sugar.Info(args...) }

// Debugw / Infow / Warnw / Errorw write a constant message with alternating key / value pairs.
func Debugw(msg string, keysAndValues ...interface{}) {
	current.Load().sugar.Debugw(msg, keysAndValues...)
}
func Infow(msg string, keysAndValues ...interface{}) {
	current.Load().sugar.Infow(msg, keysAndValues...)
}
func Warnw(msg string, keysAndValues ...interface{}) {
	current.Load().sugar.Warnw(msg, keysAndValues...)
}
func Errorw(msg string, keysAndValues ...interface{}) {
	current.Load().sugar.Errorw(msg, keysAndValues...)
}

// RecoveredPanic logs a recovered panic at ERROR with the panic value and the stack of the panicking goroutine. Call
// it from the deferred function that called recover(), so that the stack still contains the panicking frames.
func RecoveredPanic(msg string, recovered any, keysAndValues ...interface{}) {
	kv := append(keysAndValues, "panic", logmask.Text(fmt.Sprint(recovered)), "stack", string(debug.Stack()))
	current.Load().panics.Errorw(msg, kv...)
}

// Limiter lets one line through per interval and counts the lines held back in between, for conditions that would
// otherwise repeat once per message, per connection or per retry (a dependency outage, a full queue). The first
// occurrence is written at once; later ones at most once per interval with "suppressed=N" (the lines held back since
// the previous one). Safe for concurrent use.
type Limiter struct {
	every time.Duration
	mu    sync.Mutex
	last  time.Time
	held  int64
}

// NewLimiter returns a Limiter writing at most one line per every.
func NewLimiter(every time.Duration) *Limiter { return &Limiter{every: every} }

// Allow reports whether a line may be written now and, if so, how many were held back since the previous one.
func (l *Limiter) Allow() (ok bool, suppressed int64) { return l.allowAt(time.Now()) }

func (l *Limiter) allowAt(now time.Time) (bool, int64) {
	l.mu.Lock()
	defer l.mu.Unlock()
	if l.every > 0 && !l.last.IsZero() && now.Sub(l.last) < l.every {
		l.held++
		return false, 0
	}
	n := l.held
	l.held, l.last = 0, now
	return true, n
}

// Errorf writes an ERROR line when the limiter allows it, with " suppressed=N" appended.
func (l *Limiter) Errorf(template string, args ...interface{}) {
	if ok, n := l.Allow(); ok {
		current.Load().sugar.Errorf(template+" suppressed=%d", append(args, n)...)
	}
}

// Warnf writes a WARN line when the limiter allows it, with " suppressed=N" appended.
func (l *Limiter) Warnf(template string, args ...interface{}) {
	if ok, n := l.Allow(); ok {
		current.Load().sugar.Warnf(template+" suppressed=%d", append(args, n)...)
	}
}

// routeSlog makes slog.Default() write through this logger; slog.SetDefault also sends the standard log package's
// output there at INFO, so std-log lines of libraries are filtered by the configured level.
func routeSlog() {
	slog.SetDefault(slog.New(&slogHandler{}))
}
