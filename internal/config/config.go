package config

import (
	"os"
	"strings"

	"github.com/MosaviOrg/Mosavi-Switchboard-Service/internal/pkg/log"
	"github.com/MosaviOrg/Mosavi-Switchboard-Service/internal/pkg/logmask"
	"github.com/spf13/viper"
)

var EnvConfig = Env{}

type Env struct {
	Basic  Basic
	Redis  Redis
	Slack  Slack
	Limits Limits
}

// Limits bounds what one client may send (section [Limits]). 0 = the default; for the rates a negative value turns
// the limit off. The defaults are far above what the apps send (current apps send no Switchboard frames at all; all of
// their traffic is Nostr, which ws-gateway sends to the relay).
type Limits struct {
	// MaxFrameBytes is the largest client frame read (a larger one closes the connection with 1009 before it is
	// read). Every client frame is written into a shared Redis stream. Default 256 KiB, at most MaxFrameBytesCap.
	MaxFrameBytes int
	// MessageRate / MessageBurst limit the frames one connection may send (token bucket; ping / SyncCall excluded).
	// Above the rate the connection's read loop waits, so nothing is dropped. Defaults 20/s, burst 100.
	MessageRate  int
	MessageBurst int
	// CallSignalRate / CallSignalBurst limit the call-signal frames one sender (pubkey, over all its connections) may
	// relay to other clients; above the rate a signal is dropped. Defaults 10/s, burst 50.
	CallSignalRate  int
	CallSignalBurst int
	// CallSignalMaxBytes is the largest ciphertext (ct) of one call-signal; a larger one is dropped. Default 128 KiB
	// (above the largest NIP-44 ciphertext).
	CallSignalMaxBytes int
}

// Limit defaults and caps.
const (
	DefaultMaxFrameBytes      = 256 << 10
	MaxFrameBytesCap          = 1 << 20 // the services' stream entries must stay well below the shared Redis limits
	DefaultMessageRate        = 20
	DefaultMessageBurst       = 100
	DefaultCallSignalRate     = 10
	DefaultCallSignalBurst    = 50
	DefaultCallSignalMaxBytes = 128 << 10
)

// WithDefaults fills the zero values with the defaults and caps MaxFrameBytes at MaxFrameBytesCap.
func (l Limits) WithDefaults() Limits {
	def := func(v *int, d int) {
		if *v == 0 {
			*v = d
		}
	}
	if l.MaxFrameBytes <= 0 {
		l.MaxFrameBytes = DefaultMaxFrameBytes
	}
	if l.MaxFrameBytes > MaxFrameBytesCap {
		log.Warnf("config: [Limits] MaxFrameBytes %d is above %d; using %d", l.MaxFrameBytes, MaxFrameBytesCap, MaxFrameBytesCap)
		l.MaxFrameBytes = MaxFrameBytesCap
	}
	def(&l.MessageRate, DefaultMessageRate)
	def(&l.MessageBurst, DefaultMessageBurst)
	def(&l.CallSignalRate, DefaultCallSignalRate)
	def(&l.CallSignalBurst, DefaultCallSignalBurst)
	if l.CallSignalMaxBytes <= 0 {
		l.CallSignalMaxBytes = DefaultCallSignalMaxBytes
	}
	return l
}

type Slack struct {
	WebhookUrl           string
	AlertCooldownSeconds int
	AlertSource          string // deployment that sends the alert (e.g. "mosavi"), to tell deployments sharing one Slack channel apart; set it in every environment

	// Goroutine: baseline + delta
	AlertGoroutineBaseline int
	AlertGoroutineDelta    int

	// Presence
	AlertPresenceInFlightThreshold int
	AlertPresenceDispatchZeroRuns  int
	AlertPresenceSlowThreshold     int
	AlertPresenceQueuePercent      int

	// Dispatch queue
	AlertDispatchQueuePercent int

	// Redis
	AlertRedisFailThreshold int

	// Connection churn
	AlertConnChurnThreshold int
}

type Basic struct {
	Env string
	// HttpAddress is the listen address. Empty = DefaultHttpAddress (loopback only): Switchboard trusts the Pubkey and
	// Device-Id headers, so any other address must be isolated at the network level (README "Network exposure").
	HttpAddress string
	// LogLevel is debug, info, warn or error; empty = info (debug when Env is "debug"). The LOG_LEVEL environment
	// variable overrides it.
	LogLevel string
	// LogFormat is json or console; empty = json (console when Env is "debug" or "test"). The LOG_FORMAT environment
	// variable overrides it.
	LogFormat string
}

// DefaultHttpAddress is the listen address used when Basic.HttpAddress is empty (an empty address would otherwise mean
// ":http" on every interface).
const DefaultHttpAddress = "127.0.0.1:8017"

type Redis struct {
	Host          string
	Port          int
	Password      string
	SwitchboardDB int
	MomentsDB     int
	TLS           bool

	// Connection pool parameters (0 means the default)
	PoolSize       int // maximum number of connections, default 4096
	MinIdleConns   int // minimum number of idle connections, default 64
	DialTimeoutMs  int // dial timeout (milliseconds), default 2000
	PoolTimeoutMs  int // timeout waiting for an idle connection (milliseconds), default 5000
	ReadTimeoutMs  int // read timeout (milliseconds), default 10000
	WriteTimeoutMs int // write timeout (milliseconds), default 3000
}

func (b *Basic) IsRelease() bool {
	return b.Env == "release"
}

func (b *Basic) IsDebug() bool {
	return b.Env == "debug"
}

func (b *Basic) IsTest() bool {
	return b.Env == "test"
}

func init() {
	viper.SetConfigName("env")
	viper.SetConfigType("toml")
	viper.AddConfigPath(".")
}

// NewEnv first reads ENV_CONTENTS (the whole env.toml text in TOML format, e.g. injected from a secret store by the container platform)
// and parses it in memory, so it is never written to disk or into an image layer; without the variable (local development) it reads the env.toml file.
// The logger is configured here, right after the configuration is read and before anything else logs.
func NewEnv() Env {
	if contents := strings.TrimSpace(os.Getenv("ENV_CONTENTS")); contents != "" {
		if err := viper.ReadConfig(strings.NewReader(contents)); err != nil {
			log.Fatalf("config: ENV_CONTENTS cannot be parsed: %s", logmask.Error(err))
		}
	} else if err := viper.ReadInConfig(); err != nil {
		log.Fatalf("config: env.toml cannot be read: %s", logmask.Error(err))
	}
	if err := viper.Unmarshal(&EnvConfig); err != nil {
		log.Fatalf("config: configuration cannot be decoded: %s", logmask.Error(err))
	}
	// Before ConfigureLogging, so the start-up line shows the address actually used.
	if strings.TrimSpace(EnvConfig.Basic.HttpAddress) == "" {
		EnvConfig.Basic.HttpAddress = DefaultHttpAddress
	}
	ConfigureLogging(EnvConfig.Basic)
	EnvConfig.Limits = EnvConfig.Limits.WithDefaults()
	return EnvConfig
}

// ConfigureLogging applies the log level and format of [Basic] (LOG_LEVEL / LOG_FORMAT override LogLevel / LogFormat)
// and logs the effective values once.
func ConfigureLogging(b Basic) {
	level, format := b.LogLevel, b.LogFormat
	if v := strings.TrimSpace(os.Getenv("LOG_LEVEL")); v != "" {
		level = v
	}
	if v := strings.TrimSpace(os.Getenv("LOG_FORMAT")); v != "" {
		format = v
	}
	err := log.Configure(log.Options{Env: b.Env, Level: level, Format: format})
	if err != nil {
		log.Warnf("config: %v", err)
	}
	effLevel, effFormat := log.Effective()
	log.Infof("config: loaded env=%s http_address=%s log_level=%s log_format=%s", b.Env, b.HttpAddress, effLevel, effFormat)
}
