package service

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"runtime"
	"sync/atomic"
	"time"

	"github.com/MosaviOrg/Mosavi-Switchboard-Service/internal/config"
	"github.com/MosaviOrg/Mosavi-Switchboard-Service/internal/infra"
	"github.com/MosaviOrg/Mosavi-Switchboard-Service/internal/model/rum"
	"github.com/MosaviOrg/Mosavi-Switchboard-Service/internal/pkg/instance"
	"github.com/MosaviOrg/Mosavi-Switchboard-Service/internal/pkg/log"
	"github.com/MosaviOrg/Mosavi-Switchboard-Service/internal/pkg/logmask"
	"github.com/MosaviOrg/Mosavi-Switchboard-Service/internal/pkg/useragent"
	"github.com/MosaviOrg/Mosavi-Switchboard-Service/internal/util/slack"
	"github.com/lxzan/gws"
	"github.com/redis/go-redis/v9"
)

const (
	switchboardRedisPubkeySetFmt = "switchboard:pubkey:%s"
	switchboardRedisConnKeyFmt   = "switchboard:conn:%s:%s"

	switchboardClientDispatchWorkers  = 2048
	switchboardClientDispatchQueueCap = 8192
	switchboardClientDispatchEnqueue  = 50 * time.Millisecond
	switchboardRuntimeLogEvery        = 30 * time.Second
)

type switchboardClientDispatchJob struct {
	category string
	payload  []byte
}

type SwitchboardHub struct {
	Broadcaster *Broadcaster
	Redis       *infra.Redis
	Config      config.Env
	InstanceID  string
	Services    *infra.ServiceStreams

	clientDispatchQueue chan switchboardClientDispatchJob
	cancel              context.CancelFunc

	// Connection metrics
	connOpened             atomic.Int64
	connClosed             atomic.Int64
	dispatchEnqueueTimeout atomic.Int64

	// Client send limits ([Limits])
	framesThrottled   atomic.Int64 // client frames that waited for the per-connection rate limit
	callSignalDropped atomic.Int64 // call-signals dropped (too large or over the per-sender rate)

	// Client errors (logged at DEBUG, counted here)
	upgradeFailed       atomic.Int64 // refused WebSocket handshakes (missing / malformed Pubkey or Device-Id, bad upgrade request)
	clientFramesInvalid atomic.Int64 // client frames that could not be parsed or lack category / data / recipient

	// Alert cooldown trackers
	lastGoroutineAlert time.Time
	lastDispatchAlert  time.Time
	lastRedisAlert     time.Time
	lastConnChurnAlert time.Time

	// Push shard streams (switchboard_pushstream.go)
	directConns atomic.Int64 // number of direct connections (not via ws-gateway)
	push        *pushHolder  // non-nil once the direct-client holder has started (requires Redis)
}

func NewSwitchboardHub(b *Broadcaster, redis *infra.Redis, cfg config.Env, services *infra.ServiceStreams) *SwitchboardHub {
	instanceID := instance.GetID()
	return &SwitchboardHub{
		Broadcaster: b,
		Redis:       redis,
		Config:      cfg,
		InstanceID:  instanceID,
		Services:    services,
		clientDispatchQueue: make(
			chan switchboardClientDispatchJob,
			switchboardClientDispatchQueueCap,
		),
	}
}

func (h *SwitchboardHub) Start() {
	ctx, cancel := context.WithCancel(context.Background())
	h.cancel = cancel
	for i := 0; i < switchboardClientDispatchWorkers; i++ {
		go h.consumeClientDispatchQueue(ctx)
	}
	go h.logRuntimeStats(ctx)
	h.startPushStream(ctx)
	if h.Services == nil {
		log.Errorf("switchboard hub: service streams not available, client messages and presence events are not dispatched instance=%s", h.InstanceID)
	}
	log.Infof("switchboard hub: started instance=%s", h.InstanceID)
}

// Stop cancels the dispatch workers and stops the direct-client holder, which removes this instance's entries
// from the push registry. Client connections are not closed here.
func (h *SwitchboardHub) Stop() {
	log.Infof("switchboard hub: stop begin instance=%s", h.InstanceID)
	if h.cancel != nil {
		h.cancel()
	}
	h.stopPushStream()
	log.Infof("switchboard hub: stop end instance=%s", h.InstanceID)
}

// RouteOpaqueToClient routes an end-to-end encrypted call-signal to the recipient client (Direction B,
// client->client). The server injects the authenticated sender pubkey as from (the recipient derives the NIP-44
// conversation key from it, so the sender cannot impersonate someone else - decryption would fail); the ct ciphertext is passed through unchanged, not parsed and not logged.
// recipientDeviceID empty => fan-out to all devices of the pubkey; non-empty => that device only.
// The signal is written to the recipient's push shard stream: ws-gateway delivers it to gateway connections,
// the Switchboard holders to direct connections.
func (h *SwitchboardHub) RouteOpaqueToClient(senderPubkey, recipientPubkey, recipientDeviceID string, ciphertext json.RawMessage) {
	// Malformed client frames: DEBUG, counted in client_frames_invalid.
	if recipientPubkey == "" {
		h.clientFramesInvalid.Add(1)
		log.Debugf("switchboard hub: call-signal missing recipient_pubkey from=%s", logmask.Pubkey(senderPubkey))
		return
	}
	if len(ciphertext) == 0 {
		h.clientFramesInvalid.Add(1)
		log.Debugf("switchboard hub: call-signal missing data from=%s", logmask.Pubkey(senderPubkey))
		return
	}

	wrapped, err := json.Marshal(rum.CallSignalPayload{From: senderPubkey, Ct: ciphertext})
	if err != nil {
		log.Errorf("switchboard hub: marshal call-signal payload failed from=%s to=%s: %v",
			logmask.Pubkey(senderPubkey), logmask.Pubkey(recipientPubkey), err)
		return
	}

	log.Debugf(
		"[Switchboard call-signal] route from=%s to=%s device_id=%s bytes=%d",
		logmask.Pubkey(senderPubkey), logmask.Pubkey(recipientPubkey), logmask.Pubkey(recipientDeviceID), len(ciphertext),
	)
	h.sendCallSignalViaStream(recipientPubkey, recipientDeviceID, wrapped)
}

func (h *SwitchboardHub) AddClient(meta *SwitchboardClientMeta, conn *gws.Conn) {
	h.Broadcaster.AddConnection(meta.Pubkey, meta.DeviceID, conn)
	if !meta.ViaGateway {
		h.directConns.Add(1)
	}
	h.touchDirect(meta)
}

func (h *SwitchboardHub) RemoveClient(meta *SwitchboardClientMeta) {
	h.Broadcaster.RemoveConnection(meta.Pubkey, meta.DeviceID)
	if !meta.ViaGateway {
		h.directConns.Add(-1)
	}
	h.touchDirect(meta)
}

func (h *SwitchboardHub) RegisterClientConnection(meta *SwitchboardClientMeta, userAgent string) {
	if h.Redis == nil || h.Redis.Client == nil {
		return
	}
	setKey := fmt.Sprintf(switchboardRedisPubkeySetFmt, meta.Pubkey)
	connKey := fmt.Sprintf(switchboardRedisConnKeyFmt, meta.Pubkey, meta.DeviceID)
	ttl := h.clientConnTTL()
	pkTTL := h.clientPubkeyTTL()

	pipe := h.Redis.Client.TxPipeline()
	pipe.SAdd(context.Background(), setKey, meta.DeviceID)
	pipe.Expire(context.Background(), setKey, pkTTL)
	pipe.HSet(context.Background(), connKey, "instance_id", h.InstanceID)
	pipe.HSet(context.Background(), connKey, "connected_at", timeNowMillis())
	pipe.HSet(context.Background(), connKey, "user_agent", userAgent)
	pipe.Expire(context.Background(), connKey, ttl)
	if _, err := pipe.Exec(context.Background()); err != nil {
		h.Redis.FailTotal.Add(1) // redis_fail in the status line; one line per interval
		redisRegisterLog.Errorf("switchboard hub: register client failed pubkey=%s: %s", logmask.Pubkey(meta.Pubkey), logmask.Error(err))
	}
}

func (h *SwitchboardHub) RefreshClientConnection(meta *SwitchboardClientMeta) {
	if h.Redis == nil || h.Redis.Client == nil {
		return
	}
	setKey := fmt.Sprintf(switchboardRedisPubkeySetFmt, meta.Pubkey)
	connKey := fmt.Sprintf(switchboardRedisConnKeyFmt, meta.Pubkey, meta.DeviceID)
	ttl := h.clientConnTTL()
	pkTTL := h.clientPubkeyTTL()
	pipe := h.Redis.Client.TxPipeline()
	pipe.HSet(context.Background(), connKey, "last_seen", timeNowMillis())
	pipe.Expire(context.Background(), connKey, ttl)
	pipe.Expire(context.Background(), setKey, pkTTL)
	if _, err := pipe.Exec(context.Background()); err != nil {
		h.Redis.FailTotal.Add(1)
		redisRefreshLog.Errorf("switchboard hub: refresh client failed pubkey=%s: %s", logmask.Pubkey(meta.Pubkey), logmask.Error(err))
	}
}

func (h *SwitchboardHub) RemoveClientConnection(meta *SwitchboardClientMeta) {
	if h.Redis == nil || h.Redis.Client == nil {
		return
	}
	setKey := fmt.Sprintf(switchboardRedisPubkeySetFmt, meta.Pubkey)
	connKey := fmt.Sprintf(switchboardRedisConnKeyFmt, meta.Pubkey, meta.DeviceID)
	pipe := h.Redis.Client.TxPipeline()
	pipe.Del(context.Background(), connKey)
	pipe.SRem(context.Background(), setKey, meta.DeviceID)
	if _, err := pipe.Exec(context.Background()); err != nil {
		h.Redis.FailTotal.Add(1)
		redisRemoveLog.Errorf("switchboard hub: remove client failed pubkey=%s: %s", logmask.Pubkey(meta.Pubkey), logmask.Error(err))
	}
}

func (h *SwitchboardHub) DispatchClientMessage(category string, payload []byte) {
	job := switchboardClientDispatchJob{
		category: category,
		payload:  append([]byte(nil), payload...),
	}
	timer := time.NewTimer(switchboardClientDispatchEnqueue)
	defer timer.Stop()
	select {
	case h.clientDispatchQueue <- job:
		return
	case <-timer.C:
		h.dispatchEnqueueTimeout.Add(1) // dispatch_enqueue_timeout in the status line; one line per interval
		dispatchEnqueueLog.Errorf(
			"switchboard hub: enqueue client dispatch timeout, message dropped instance=%s category=%s queue_len=%d",
			h.InstanceID,
			category,
			len(h.clientDispatchQueue),
		)
		return
	}
}

func (h *SwitchboardHub) consumeClientDispatchQueue(ctx context.Context) {
	for {
		select {
		case <-ctx.Done():
			return
		case job := <-h.clientDispatchQueue:
			h.safeDispatchClientMessageNow(job)
		}
	}
}

func (h *SwitchboardHub) safeDispatchClientMessageNow(job switchboardClientDispatchJob) {
	defer func() {
		if r := recover(); r != nil {
			log.RecoveredPanic("switchboard hub: client dispatch panic recovered", r, "category", job.category)
		}
	}()
	h.dispatchClientMessageNow(job.category, job.payload)
}

func (h *SwitchboardHub) logRuntimeStats(ctx context.Context) {
	ticker := time.NewTicker(switchboardRuntimeLogEvery)
	defer ticker.Stop()

	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			var mem runtime.MemStats
			runtime.ReadMemStats(&mem)
			clientPubkeys := 0
			clientConns := 0
			if h.Broadcaster != nil {
				clientPubkeys = h.Broadcaster.PubkeyCount()
				clientConns = h.Broadcaster.ConnectionCount()
			}
			goroutines := runtime.NumGoroutine()
			queueLen := len(h.clientDispatchQueue)

			// Swap connection counters
			connOpened := h.connOpened.Swap(0)
			connClosed := h.connClosed.Swap(0)
			dispatchTimeout := h.dispatchEnqueueTimeout.Swap(0)

			// Swap Redis counters
			var redisFail, redisSlow int64
			var redisPoolHits, redisPoolMisses, redisPoolTimeouts uint32
			var redisPoolTotalConns, redisPoolIdleConns uint32
			if h.Redis != nil {
				redisFail = h.Redis.FailTotal.Swap(0)
				redisSlow = h.Redis.SlowTotal.Swap(0)
				if h.Redis.Client != nil {
					ps := h.Redis.Client.PoolStats()
					redisPoolHits = ps.Hits
					redisPoolMisses = ps.Misses
					redisPoolTimeouts = ps.Timeouts
					redisPoolTotalConns = ps.TotalConns
					redisPoolIdleConns = ps.IdleConns
				}
			}

			log.Infof(
				"switchboard hub status: runtime stats instance=%s goroutines=%d client_pubkeys=%d client_conns=%d conn_opened=%d conn_closed=%d dispatch_queue_len=%d dispatch_queue_cap=%d dispatch_enqueue_timeout=%d redis_fail=%d redis_slow=%d redis_pool_hits=%d redis_pool_misses=%d redis_pool_timeouts=%d redis_pool_total_conns=%d redis_pool_idle_conns=%d heap_alloc=%d heap_inuse=%d heap_released=%d stack_inuse=%d sys=%d num_gc=%d %s",
				h.InstanceID,
				goroutines,
				clientPubkeys,
				clientConns,
				connOpened,
				connClosed,
				queueLen,
				cap(h.clientDispatchQueue),
				dispatchTimeout,
				redisFail,
				redisSlow,
				redisPoolHits,
				redisPoolMisses,
				redisPoolTimeouts,
				redisPoolTotalConns,
				redisPoolIdleConns,
				mem.HeapAlloc,
				mem.HeapInuse,
				mem.HeapReleased,
				mem.StackInuse,
				mem.Sys,
				mem.NumGC,
				h.pushStatsLog(), // new fields are only appended at the end of the line
			)

			slackCfg := h.Config.Slack
			cooldown := time.Duration(slackCfg.AlertCooldownSeconds) * time.Second

			h.checkGoroutineAlert(slackCfg, cooldown, goroutines, clientConns, queueLen, &mem)
			h.checkDispatchQueueAlert(slackCfg, cooldown, queueLen, clientConns)
			h.checkRedisAlert(slackCfg, cooldown, redisFail, redisSlow)
			h.checkConnChurnAlert(slackCfg, cooldown, connOpened, connClosed, clientConns)
		}
	}
}

func (h *SwitchboardHub) envLabel() string {
	return h.Config.Basic.Env
}

func (h *SwitchboardHub) sendAlert(handle, msg string) {
	tagged := fmt.Sprintf("[env=%s] %s", h.envLabel(), msg)
	go func() {
		if err := slack.ReportMsg(handle, tagged, h.Config); err != nil {
			log.Errorf("switchboard hub: slack alert not delivered handle=%s: %s", handle, logmask.Error(err))
		}
	}()
}

func (h *SwitchboardHub) checkGoroutineAlert(cfg config.Slack, cooldown time.Duration, goroutines, clientConns, queueLen int, mem *runtime.MemStats) {
	threshold := cfg.AlertGoroutineBaseline + cfg.AlertGoroutineDelta
	if threshold <= 0 || goroutines <= threshold {
		return
	}
	if time.Since(h.lastGoroutineAlert) <= cooldown {
		return
	}
	h.lastGoroutineAlert = time.Now()
	h.sendAlert("switchboard-hub", fmt.Sprintf(
		"[ALERT] Goroutine increase abnormal\ninstance=%s\ngoroutines=%d (baseline=%d delta=%d threshold=%d)\nclient_conns=%d\nqueue_len=%d\nheap_inuse=%dMB\nstack_inuse=%dMB",
		h.InstanceID, goroutines, cfg.AlertGoroutineBaseline, cfg.AlertGoroutineDelta, threshold,
		clientConns, queueLen, mem.HeapInuse/1024/1024, mem.StackInuse/1024/1024,
	))
}

func (h *SwitchboardHub) checkDispatchQueueAlert(cfg config.Slack, cooldown time.Duration, queueLen, clientConns int) {
	if cfg.AlertDispatchQueuePercent <= 0 {
		return
	}
	queueCap := cap(h.clientDispatchQueue)
	if queueLen <= queueCap*cfg.AlertDispatchQueuePercent/100 {
		return
	}
	if time.Since(h.lastDispatchAlert) <= cooldown {
		return
	}
	h.lastDispatchAlert = time.Now()
	pct := float64(queueLen) / float64(queueCap) * 100
	h.sendAlert("switchboard-hub", fmt.Sprintf(
		"[ALERT] Dispatch queue backlog\ninstance=%s\ndispatch_queue_len=%d/%d (%.0f%%)\nclient_conns=%d",
		h.InstanceID, queueLen, queueCap, pct, clientConns,
	))
}

func (h *SwitchboardHub) checkRedisAlert(cfg config.Slack, cooldown time.Duration, redisFail, redisSlow int64) {
	if cfg.AlertRedisFailThreshold <= 0 || redisFail <= int64(cfg.AlertRedisFailThreshold) {
		return
	}
	if time.Since(h.lastRedisAlert) <= cooldown {
		return
	}
	h.lastRedisAlert = time.Now()
	h.sendAlert("switchboard-hub", fmt.Sprintf(
		"[ALERT] Redis operations abnormal\ninstance=%s\nredis_fail=%d (threshold=%d)\nredis_slow=%d",
		h.InstanceID, redisFail, cfg.AlertRedisFailThreshold, redisSlow,
	))
}

func (h *SwitchboardHub) checkConnChurnAlert(cfg config.Slack, cooldown time.Duration, opened, closed int64, clientConns int) {
	if cfg.AlertConnChurnThreshold <= 0 {
		return
	}
	churn := opened + closed
	if churn <= int64(cfg.AlertConnChurnThreshold) {
		return
	}
	if time.Since(h.lastConnChurnAlert) <= cooldown {
		return
	}
	h.lastConnChurnAlert = time.Now()
	h.sendAlert("switchboard-hub", fmt.Sprintf(
		"[ALERT] Connection churn\ninstance=%s\nconn_opened=%d conn_closed=%d\nchurn=%d/30s (threshold=%d)\nclient_conns=%d",
		h.InstanceID, opened, closed, churn, cfg.AlertConnChurnThreshold, clientConns,
	))
}

func (h *SwitchboardHub) dispatchClientMessageNow(category string, payload []byte) {
	if h.Services == nil {
		return // reported once at Start
	}
	if err := h.Services.SendToService(context.Background(), category, payload); err != nil {
		if errors.Is(err, infra.ErrNoService) {
			// the category comes from the client; counted in svc_stream_no_service
			log.Debugf("switchboard hub: client message dropped, no service for category=%s", category)
			return
		}
		serviceSendLog.Errorf("switchboard hub: send client message failed category=%s: %s", category, logmask.Error(err))
	}
}

func (h *SwitchboardHub) DispatchPresence(payload []byte) {
	if h.Services == nil {
		return // reported once at Start
	}
	// Parse environment to decide whether this presence event goes to the pre- prefixed service categories or to the base ones.
	var envelope struct {
		Environment string `json:"environment"`
	}
	environment := ""
	if err := json.Unmarshal(payload, &envelope); err == nil {
		environment = envelope.Environment
	}
	if err := h.Services.SendPresenceToAll(context.Background(), payload, environment); err != nil {
		presenceSendLog.Errorf("switchboard hub: send presence failed: %s", logmask.Error(err))
	}
}

// ResolveDispatchCategory (Direction A) resolves the category, using the client UA, to the downstream category actually used for delivery:
//   - chat-call / moments / channel-call: when the UA contains Environment/pre, the pre- prefix routes to the pre environment
//     (only these three categories have pre environment variants).
//   - any other category is returned unchanged. The client version plays no part.
func (h *SwitchboardHub) ResolveDispatchCategory(category, userAgent string) string {
	if useragent.ExtractEnvironmentFromUA(userAgent) == "pre" {
		switch category {
		case switchboardCallCategory, switchboardMomentsCategory, switchboardChannelCategory:
			return "pre-" + category
		}
	}
	return category
}

func (h *SwitchboardHub) HasFreshSameDeviceConn(pubkey, deviceID string) (string, time.Time, bool) {
	if h.Redis == nil || h.Redis.Client == nil {
		return h.Broadcaster.HasFreshSameDeviceConn(pubkey, deviceID)
	}
	base, currentTS, ok := splitDeviceTimestamp(deviceID)
	if !ok || base == "" {
		return "", time.Time{}, false
	}
	setKey := fmt.Sprintf(switchboardRedisPubkeySetFmt, pubkey)
	deviceIDs, err := h.Redis.Client.SMembers(context.Background(), setKey).Result()
	if err != nil && !redis.HasErrorPrefix(err, "WRONGTYPE") {
		h.Redis.FailTotal.Add(1)
		redisLookupLog.Errorf("switchboard hub: resolve device ids failed pubkey=%s: %s", logmask.Pubkey(pubkey), logmask.Error(err))
		return "", time.Time{}, false
	}

	var (
		bestID string
		bestTS time.Time
		found  bool
	)

	for _, id := range deviceIDs {
		curBase, ts, ok := splitDeviceTimestamp(id)
		if !ok || curBase != base || !ts.After(currentTS) {
			continue
		}
		if _, ok := h.lookupInstanceForDevice(pubkey, id); !ok {
			continue
		}
		if !found || ts.Before(bestTS) {
			bestTS = ts
			bestID = id
			found = true
		}
	}

	if found {
		return bestID, bestTS, true
	}
	return "", time.Time{}, false
}

func (h *SwitchboardHub) lookupInstanceForDevice(pubkey, deviceID string) (string, bool) {
	if deviceID == "" {
		return "", false
	}
	connKey := fmt.Sprintf(switchboardRedisConnKeyFmt, pubkey, deviceID)
	instanceID, err := h.Redis.Client.HGet(context.Background(), connKey, "instance_id").Result()
	if err != nil {
		if !redis.HasErrorPrefix(err, "WRONGTYPE") && err != redis.Nil {
			h.Redis.FailTotal.Add(1)
			redisLookupLog.Errorf("switchboard hub: lookup instance failed pubkey=%s: %s", logmask.Pubkey(pubkey), logmask.Error(err))
		}
		return "", false
	}
	return instanceID, instanceID != ""
}

func (h *SwitchboardHub) clientConnTTL() time.Duration {
	return 2 * (switchboardLongPingInterval + switchboardLongPingWait)
}

// clientPubkeyTTL returns TTL for the pubkey set keys.
// Longer than connTTL because they are shared across devices;
// refreshed on every ping so they stay alive during normal operation,
// but auto-expire within 5 min after a crash.
func (h *SwitchboardHub) clientPubkeyTTL() time.Duration {
	return 5 * time.Minute
}

func timeNowMillis() int64 {
	return time.Now().UnixMilli()
}
