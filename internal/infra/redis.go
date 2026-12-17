package infra

import (
	"context"
	"crypto/tls"
	"fmt"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/MosaviOrg/Mosavi-Switchboard-Service/internal/config"
	"github.com/MosaviOrg/Mosavi-Switchboard-Service/internal/pkg/log"
	"github.com/MosaviOrg/Mosavi-Switchboard-Service/internal/pkg/logmask"
	"github.com/redis/go-redis/v9"
)

// redisLogger receives go-redis's own diagnostics (pool dial failures, discarded connections). Its default logger
// writes them to stderr with the server address, once per attempt: while Redis is down the pool refiller alone writes
// hundreds of lines per second. Here: one WARN per 30 s, addresses removed.
type redisLogger struct{ lim *log.Limiter }

func (l redisLogger) Printf(_ context.Context, format string, v ...interface{}) {
	msg := logmask.Text(fmt.Sprintf(format, v...))
	if !strings.HasPrefix(msg, "redis:") {
		msg = "redis: " + msg
	}
	l.lim.Warnf("%s", msg)
}

var setRedisLogger sync.Once

func installRedisLogger() {
	setRedisLogger.Do(func() { redis.SetLogger(redisLogger{lim: log.NewLimiter(30 * time.Second)}) })
}

type Redis struct {
	Client    *redis.Client
	FailTotal atomic.Int64
	SlowTotal atomic.Int64
}

type MomentsRedis struct {
	Client *redis.Client
}

func redisPoolSize(v, def int) int {
	if v > 0 {
		return v
	}
	return def
}

func redisTimeout(ms, defMs int) time.Duration {
	if ms > 0 {
		return time.Duration(ms) * time.Millisecond
	}
	return time.Duration(defMs) * time.Millisecond
}

func NewRedis(config config.Env) *Redis {
	installRedisLogger()
	envRedis := config.Redis

	options := &redis.Options{
		Addr:         envRedis.Host + ":" + strconv.Itoa(envRedis.Port),
		Password:     envRedis.Password,
		DB:           envRedis.SwitchboardDB,
		DialTimeout:  redisTimeout(envRedis.DialTimeoutMs, 2000),
		ReadTimeout:  redisTimeout(envRedis.ReadTimeoutMs, 10000),
		WriteTimeout: redisTimeout(envRedis.WriteTimeoutMs, 3000),
		PoolSize:     redisPoolSize(envRedis.PoolSize, 4096),
		MinIdleConns: redisPoolSize(envRedis.MinIdleConns, 64),
		PoolTimeout:  redisTimeout(envRedis.PoolTimeoutMs, 5000),
	}

	if envRedis.TLS {
		options.TLSConfig = &tls.Config{
			MinVersion: tls.VersionTLS12,
		}
	}

	client := redis.NewClient(options)

	return &Redis{Client: client}
}

func NewMomentsRedis(config config.Env) *MomentsRedis {
	installRedisLogger()
	envRedis := config.Redis

	options := &redis.Options{
		Addr:         envRedis.Host + ":" + strconv.Itoa(envRedis.Port),
		Password:     envRedis.Password,
		DB:           envRedis.MomentsDB,
		DialTimeout:  redisTimeout(envRedis.DialTimeoutMs, 2000),
		ReadTimeout:  redisTimeout(envRedis.ReadTimeoutMs, 10000),
		WriteTimeout: redisTimeout(envRedis.WriteTimeoutMs, 3000),
		PoolSize:     redisPoolSize(envRedis.PoolSize, 4096),
		MinIdleConns: redisPoolSize(envRedis.MinIdleConns, 64),
		PoolTimeout:  redisTimeout(envRedis.PoolTimeoutMs, 5000),
	}

	if envRedis.TLS {
		options.TLSConfig = &tls.Config{
			MinVersion: tls.VersionTLS12,
		}
	}

	client := redis.NewClient(options)

	return &MomentsRedis{Client: client}
}
