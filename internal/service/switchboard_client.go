package service

import (
	"context"
	"encoding/json"
	"fmt"
	"hash/fnv"
	"net/http"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/MosaviOrg/Mosavi-Switchboard-Service/internal/config"
	"github.com/MosaviOrg/Mosavi-Switchboard-Service/internal/model/rum"
	"github.com/MosaviOrg/Mosavi-Switchboard-Service/internal/pkg/apicontext"
	"github.com/MosaviOrg/Mosavi-Switchboard-Service/internal/pkg/log"
	"github.com/MosaviOrg/Mosavi-Switchboard-Service/internal/pkg/logmask"
	"github.com/MosaviOrg/Mosavi-Switchboard-Service/internal/pkg/useragent"
	"github.com/lxzan/gws"
)

const (
	switchboardPresenceOnline       = "online"
	switchboardPresenceOffline      = "offline"
	switchboardPresenceRateTTL      = 3 * time.Second
	switchboardPresenceOfflineDelay = 1 * time.Second
	switchboardRedisRefreshMinEvery = 2 * time.Second
	switchboardSideEffectWorkers    = 2048
	switchboardSideEffectQueueCap   = 8192
	switchboardSideEffectEnqueue    = 50 * time.Millisecond
	switchboardPresenceWorkers      = 2048
	switchboardPresenceQueueCap     = 8192
	switchboardMapRebuildInterval   = 5 * time.Minute
)

type SwitchboardClientHandler struct {
	Hub *SwitchboardHub

	limits      config.Limits  // [Limits] with defaults applied
	callSignals *senderLimiter // per-sender call-signal rate (nil = off)

	ctx    context.Context
	cancel context.CancelFunc

	presenceMu        sync.Mutex
	lastPresenceSent  map[string]time.Time
	pendingOffline    map[string]*time.Timer
	sideEffectBuckets []chan switchboardClientSideEffectJob
	presenceQueue     chan switchboardPresenceJob

	presenceInFlight    atomic.Int64
	presenceTotal       atomic.Int64
	presenceRateLimited atomic.Int64
	presenceDispatched  atomic.Int64
	presenceSlowCount   atomic.Int64

	dispatchZeroRuns  int
	lastPresenceAlert time.Time
	lastMapRebuild    time.Time
}

type switchboardPresenceJob struct {
	meta  *SwitchboardClientMeta
	event string
}

type SwitchboardClientServer struct {
	handler  *SwitchboardClientHandler
	upgrader *gws.Upgrader
}

type SwitchboardClientState struct {
	Meta        *SwitchboardClientMeta
	ConnectedAt time.Time
	Deadline    time.Time
	UserAgent   string

	mu               sync.Mutex
	lastRedisRefresh time.Time
	refreshInFlight  bool

	limiter *connLimiter // per-connection frame rate ([Limits] MessageRate); nil = off
}

type switchboardClientSideEffectJob struct {
	kind      string
	meta      *SwitchboardClientMeta
	userAgent string
	event     string
	state     *SwitchboardClientState
}

const (
	switchboardSideEffectRegister = "register"
	switchboardSideEffectRemove   = "remove"
	switchboardSideEffectPresence = "presence"
	switchboardSideEffectRefresh  = "refresh"
)

func NewSwitchboardClientServer(hub *SwitchboardHub) *SwitchboardClientServer {
	ctx, cancel := context.WithCancel(context.Background())
	buckets := make([]chan switchboardClientSideEffectJob, switchboardSideEffectWorkers)
	for i := range buckets {
		buckets[i] = make(chan switchboardClientSideEffectJob, 1024)
	}
	limits := hub.Config.Limits.WithDefaults()
	handler := &SwitchboardClientHandler{
		Hub:               hub,
		limits:            limits,
		callSignals:       newSenderLimiter(limits.CallSignalRate, limits.CallSignalBurst),
		ctx:               ctx,
		cancel:            cancel,
		lastPresenceSent:  make(map[string]time.Time),
		pendingOffline:    make(map[string]*time.Timer),
		sideEffectBuckets: buckets,
		presenceQueue:     make(chan switchboardPresenceJob, switchboardPresenceQueueCap),
	}
	for i, ch := range handler.sideEffectBuckets {
		go handler.consumeSideEffectBucket(i, ch)
	}
	for i := 0; i < switchboardPresenceWorkers; i++ {
		go handler.consumePresenceQueue()
	}
	go handler.logSideEffectStats()
	// recoveringEvent: a panic in a callback is logged with its stack and closes only that connection (gws runs the
	// callbacks on the connection's read goroutine, where an unrecovered panic would end the process).
	upgrader := gws.NewUpgrader(recoveringEvent{inner: handler}, &gws.ServerOption{
		Authorize: switchboardClientAuthorize,
		// Every client frame ends up in a shared Redis stream: bound it before it is read (gws checks the frame header
		// and the running total of a fragmented message, and closes with 1009).
		ReadMaxPayloadSize: limits.MaxFrameBytes,
		Recovery:           gwsRecovery,
		Logger:             gwsLogger{},
	})
	return &SwitchboardClientServer{
		handler:  handler,
		upgrader: upgrader,
	}
}

// Stop cancels the handler context, causing all worker goroutines to exit.
func (s *SwitchboardClientServer) Stop() {
	if s.handler != nil {
		s.handler.cancel()
	}
}

func (s *SwitchboardClientServer) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	ws, err := s.upgrader.Upgrade(w, r)
	if err != nil {
		// A refused handshake (missing / malformed client headers) is a client error: counted in the status line.
		s.handler.Hub.upgradeFailed.Add(1)
		log.Debugf("switchboard: client upgrade failed: %s", logmask.Error(err))
		http.Error(w, "Failed to upgrade WebSocket", http.StatusInternalServerError)
		return
	}
	go readLoop(ws)
}

func (h *SwitchboardClientHandler) OnOpen(ws *gws.Conn) {
	meta, ok := switchboardClientMeta(ws)
	if !ok {
		log.Warn("switchboard: client metadata missing")
		_ = ws.WriteClose(1008, []byte("client metadata missing"))
		return
	}
	deadline := time.Now().Add(2*switchboardLongPingInterval + switchboardLongPingWait)
	if err := ws.SetDeadline(deadline); err != nil {
		// the socket is already gone (client disconnected during the handshake)
		log.Debugf("switchboard: set deadline failed pubkey=%s: %s", logmask.Pubkey(meta.Pubkey), logmask.Error(err))
		_ = ws.WriteClose(1000, []byte("set deadline failed"))
		return
	}
	state := &SwitchboardClientState{
		Meta:        meta,
		ConnectedAt: time.Now(),
		Deadline:    deadline,
		UserAgent:   switchboardClientUserAgent(ws),
		limiter:     newConnLimiter(h.limits.MessageRate, h.limits.MessageBurst),
	}
	ws.Session().Store(switchboardSessionClientStateKey, state)
	h.Hub.AddClient(meta, ws)
	h.Hub.connOpened.Add(1)
	h.registerClientConnectionAsync(state)
	// Per connection: DEBUG (opened / closed counts are in the 30 s status line).
	log.Debugf(
		"switchboard: client connected pubkey=%s device_id=%s version=%q via_gateway=%t",
		logmask.Pubkey(meta.Pubkey),
		logmask.Pubkey(meta.DeviceID),
		useragent.ExtractVersionFromUA(state.UserAgent),
		meta.ViaGateway,
	)
	h.dispatchPresenceAsync(meta, switchboardPresenceOnline)
}

func (h *SwitchboardClientHandler) OnClose(ws *gws.Conn, err error) {
	state, ok := switchboardClientState(ws)
	if !ok {
		// OnOpen did not finish (metadata missing or the socket already gone)
		log.Debugf("switchboard: client closed before it was registered err=%s", closeReason(err))
		return
	}
	log.Debugf(
		"switchboard: client closed pubkey=%s device_id=%s duration=%s err=%s",
		logmask.Pubkey(state.Meta.Pubkey),
		logmask.Pubkey(state.Meta.DeviceID),
		time.Since(state.ConnectedAt).Round(time.Second),
		closeReason(err),
	)
	h.Hub.RemoveClient(state.Meta)
	h.Hub.connClosed.Add(1)
	h.removeClientConnectionAsync(state.Meta)
	deadline := state.Deadline
	nearestDeviceID, nearestConnTS, nearestExists := h.Hub.HasFreshSameDeviceConn(state.Meta.Pubkey, state.Meta.DeviceID)
	if nearestExists && nearestConnTS.Before(deadline.Add(2*switchboardLongPingInterval+switchboardLongPingWait)) {
		log.Debugf(
			"switchboard: fresh same-device connection exists, offline skipped pubkey=%s device_id=%s deadline=%s nearest_device_id=%s nearest_connected_at=%s",
			logmask.Pubkey(state.Meta.Pubkey),
			logmask.Pubkey(state.Meta.DeviceID),
			deadline.Format(time.RFC3339Nano),
			logmask.Pubkey(nearestDeviceID),
			nearestConnTS.Format(time.RFC3339Nano),
		)
		return
	}
	h.dispatchPresenceAsync(state.Meta, switchboardPresenceOffline)
}

func (h *SwitchboardClientHandler) OnPing(ws *gws.Conn, payload []byte) {
	meta, _ := switchboardClientMeta(ws)
	log.Debugf(
		"switchboard: client ping frame received pubkey=%s device_id=%s bytes=%d",
		switchboardClientLogPubkey(meta),
		switchboardClientLogDeviceID(meta),
		len(payload),
	)
	meta = h.updateClientActivityDeadline(ws, 2*switchboardLongPingInterval+switchboardLongPingWait, "set deadline failed")
	if err := ws.WritePong(payload); err != nil {
		log.Debugf("switchboard: pong failed pubkey=%s: %s", switchboardClientLogPubkey(meta), logmask.Error(err))
		return
	}
	h.scheduleClientConnectionRefresh(ws, meta)
}

func (h *SwitchboardClientHandler) OnPong(ws *gws.Conn, payload []byte) {
	meta, _ := switchboardClientMeta(ws)
	log.Debugf(
		"switchboard: client pong frame received pubkey=%s device_id=%s bytes=%d",
		switchboardClientLogPubkey(meta),
		switchboardClientLogDeviceID(meta),
		len(payload),
	)
	meta = h.updateClientActivityDeadline(ws, 2*switchboardLongPingInterval+switchboardLongPingWait, "set pong deadline failed")
	h.scheduleClientConnectionRefresh(ws, meta)
}

func (h *SwitchboardClientHandler) OnMessage(ws *gws.Conn, message *gws.Message) {
	defer func() {
		if err := message.Close(); err != nil {
			log.Errorf("switchboard: close message failed: %v", err)
		}
	}()
	b := message.Bytes()
	meta, _ := switchboardClientMeta(ws)
	if len(b) == 4 && string(b) == "ping" {
		log.Debugf(
			"[Switchboard Recv] client: message received pubkey=%s device_id=%s category=ping opcode=%d bytes=%d",
			switchboardClientLogPubkey(meta),
			switchboardClientLogDeviceID(meta),
			message.Opcode,
			len(b),
		)
		meta := h.updateClientActivityDeadline(ws, 2*switchboardLongPingInterval+switchboardLongPingWait, "set deadline failed")
		if err := ws.WriteMessage(gws.OpcodeText, []byte("pong")); err != nil {
			log.Debugf("switchboard: text pong failed pubkey=%s: %s", switchboardClientLogPubkey(meta), logmask.Error(err))
			return
		}
		h.scheduleClientConnectionRefresh(ws, meta)
		return
	}
	if len(b) == 8 && string(b) == "SyncCall" {
		log.Debugf(
			"[Switchboard Recv] client: message received pubkey=%s device_id=%s category=SyncCall opcode=%d bytes=%d",
			switchboardClientLogPubkey(meta),
			switchboardClientLogDeviceID(meta),
			message.Opcode,
			len(b),
		)
		meta := h.updateClientActivityDeadline(ws, 2*switchboardLongPingInterval+switchboardLongPingWait, "set sync deadline failed")
		h.scheduleClientConnectionRefresh(ws, meta)
		return
	}
	meta, ok := switchboardClientMeta(ws)
	if !ok {
		log.Warn("switchboard: client metadata missing")
		return
	}
	// Per-connection send rate: wait for a token (this connection's read loop only; nothing is dropped).
	if state, ok := switchboardClientState(ws); ok && state != nil {
		if d := state.limiter.wait(); d > 0 {
			h.Hub.framesThrottled.Add(1)
			time.Sleep(d)
		}
	}
	// Malformed client frames: DEBUG per frame, counted (client_frames_invalid in the status line).
	payload, err := decodeClientPayload(b)
	if err != nil {
		h.Hub.clientFramesInvalid.Add(1)
		log.Debugf(
			"switchboard: invalid client payload pubkey=%s device_id=%s opcode=%d bytes=%d err=%v",
			switchboardClientLogPubkey(meta),
			switchboardClientLogDeviceID(meta),
			message.Opcode,
			len(b),
			err,
		)
		return
	}
	payload.Category = strings.TrimSpace(payload.Category)
	if payload.Category == "" || len(payload.Data) == 0 {
		h.Hub.clientFramesInvalid.Add(1)
		log.Debugf("switchboard: client payload missing category or data pubkey=%s device_id=%s",
			switchboardClientLogPubkey(meta), switchboardClientLogDeviceID(meta))
		return
	}
	log.Debugf(
		"[Switchboard Recv] client: message received pubkey=%s device_id=%s category=%s opcode=%d bytes=%d",
		switchboardClientLogPubkey(meta),
		switchboardClientLogDeviceID(meta),
		payload.Category,
		message.Opcode,
		len(b),
	)
	activityMeta := h.updateClientActivityDeadline(ws, 2*switchboardLongPingInterval+switchboardLongPingWait, "set message deadline failed")
	h.scheduleClientConnectionRefresh(ws, activityMeta)
	// call-signal: end-to-end encrypted call signalling, routed client->client directly, not dispatched to the services.
	// Routing fields and ciphertext are both in Data (SwitchboardClientMsg stays generic); the server parses only the outer routing,
	// not the ct ciphertext; the sender pubkey is always taken from the authenticated connection (meta.Pubkey), a from in the payload is ignored.
	if payload.Category == switchboardCallSignalCategory {
		var req rum.CallSignalPayload
		if err := json.Unmarshal(payload.Data, &req); err != nil {
			h.Hub.clientFramesInvalid.Add(1)
			log.Debugf("switchboard: invalid call-signal data pubkey=%s err=%v", switchboardClientLogPubkey(meta), err)
			return
		}
		// Any user can address a signal to anyone (Switchboard keeps no call state to check against), so the size of
		// one signal and the rate per sender are bounded; a signal over either limit is dropped.
		if len(req.Ct) > h.limits.CallSignalMaxBytes {
			h.Hub.callSignalDropped.Add(1) // client-controlled: DEBUG, counted in call_signal_dropped
			log.Debugf("switchboard: call-signal dropped, ct too large pubkey=%s bytes=%d max=%d",
				switchboardClientLogPubkey(meta), len(req.Ct), h.limits.CallSignalMaxBytes)
			return
		}
		if !h.callSignals.allow(meta.Pubkey) {
			if h.Hub.callSignalDropped.Add(1)%100 == 1 { // one line per 100 drops: the sender controls the volume
				log.Warnf("switchboard: call-signal dropped, rate limit pubkey=%s", switchboardClientLogPubkey(meta))
			}
			return
		}
		h.Hub.RouteOpaqueToClient(meta.Pubkey, req.RecipientPubkey, req.RecipientDeviceID, req.Ct)
		return
	}
	envelope := rum.SwitchboardClientEnvelope{
		Type:       switchboardKindClientMessage,
		Pubkey:     meta.Pubkey,
		DeviceId:   meta.DeviceID,
		Category:   payload.Category,
		EncryptKey: payload.EncryptKey,
		Data:       payload.Data,
		Timestamp:  time.Now().Unix(),
	}
	body, err := json.Marshal(envelope)
	if err != nil {
		log.Errorf("switchboard: marshal client envelope failed category=%s pubkey=%s: %v",
			payload.Category, switchboardClientLogPubkey(meta), err)
		return
	}
	// Resolve the delivery category from the client UA:
	//   - chat-call / moments / channel-call: pre environment clients get the pre- prefix
	// The category in the client payload stays unchanged.
	userAgent := ""
	if state, ok := switchboardClientState(ws); ok && state != nil {
		userAgent = state.UserAgent
	}
	dispatchCategory := h.Hub.ResolveDispatchCategory(payload.Category, userAgent)
	h.Hub.DispatchClientMessage(dispatchCategory, body)
}

func decodeClientPayload(raw []byte) (rum.SwitchboardClientMsg, error) {
	var payload rum.SwitchboardClientMsg
	if err := json.Unmarshal(raw, &payload); err == nil {
		return payload, nil
	}
	if legacy, ok := parseLegacyCallPayload(raw); ok {
		return legacy, nil
	}
	return rum.SwitchboardClientMsg{}, fmt.Errorf("invalid client payload")
}

func parseLegacyCallPayload(raw []byte) (rum.SwitchboardClientMsg, bool) {
	var parts []json.RawMessage
	if err := json.Unmarshal(raw, &parts); err != nil || len(parts) < 2 {
		return rum.SwitchboardClientMsg{}, false
	}
	var cmd string
	if err := json.Unmarshal(parts[0], &cmd); err != nil {
		return rum.SwitchboardClientMsg{}, false
	}
	cmd = strings.TrimSpace(cmd)
	if cmd == "" {
		return rum.SwitchboardClientMsg{}, false
	}
	data := unwrapCallPayload(parts[1])
	normalized, err := json.Marshal(struct {
		Cmd  string          `json:"cmd"`
		Data json.RawMessage `json:"data"`
	}{
		Cmd:  cmd,
		Data: data,
	})
	if err != nil {
		return rum.SwitchboardClientMsg{}, false
	}
	return rum.SwitchboardClientMsg{
		Category: switchboardCallCategory,
		Data:     normalized,
	}, true
}

func switchboardClientState(ws *gws.Conn) (*SwitchboardClientState, bool) {
	raw, ok := ws.Session().Load(switchboardSessionClientStateKey)
	if !ok {
		return nil, false
	}
	state, ok := raw.(*SwitchboardClientState)
	return state, ok
}

func (h *SwitchboardClientHandler) updateClientDeadline(ws *gws.Conn, deadline time.Time) {
	state, ok := switchboardClientState(ws)
	if !ok {
		return
	}
	state.Deadline = deadline
	ws.Session().Store(switchboardSessionClientStateKey, state)
}

func (h *SwitchboardClientHandler) updateClientActivityDeadline(ws *gws.Conn, ttl time.Duration, errMsg string) *SwitchboardClientMeta {
	deadline := time.Now().Add(ttl)
	if err := ws.SetDeadline(deadline); err != nil {
		// fails only when the socket is already closed (client gone)
		log.Debugf("switchboard: %s: %s", errMsg, logmask.Error(err))
	}
	h.updateClientDeadline(ws, deadline)
	if state, ok := switchboardClientState(ws); ok {
		return state.Meta
	}
	return nil
}

func (h *SwitchboardClientHandler) refreshClientConnection(meta *SwitchboardClientMeta) {
	if meta == nil {
		return
	}
	h.Hub.RefreshClientConnection(meta)
}

func (h *SwitchboardClientHandler) registerClientConnectionAsync(state *SwitchboardClientState) {
	if state == nil || state.Meta == nil {
		return
	}
	h.enqueueSideEffect(switchboardClientSideEffectJob{
		kind:      switchboardSideEffectRegister,
		meta:      cloneSwitchboardClientMeta(state.Meta),
		userAgent: state.UserAgent,
		state:     state,
	})
}

func (h *SwitchboardClientHandler) removeClientConnectionAsync(meta *SwitchboardClientMeta) {
	if meta == nil {
		return
	}
	h.enqueueSideEffect(switchboardClientSideEffectJob{
		kind: switchboardSideEffectRemove,
		meta: cloneSwitchboardClientMeta(meta),
	})
}

func (h *SwitchboardClientHandler) dispatchPresenceAsync(meta *SwitchboardClientMeta, event string) {
	if meta == nil {
		return
	}
	h.enqueueSideEffect(switchboardClientSideEffectJob{
		kind:  switchboardSideEffectPresence,
		meta:  cloneSwitchboardClientMeta(meta),
		event: event,
	})
}

func (h *SwitchboardClientHandler) scheduleClientConnectionRefresh(ws *gws.Conn, meta *SwitchboardClientMeta) {
	if meta == nil {
		return
	}
	state, ok := switchboardClientState(ws)
	if !ok || state == nil {
		return
	}

	state.mu.Lock()
	if state.refreshInFlight {
		state.mu.Unlock()
		return
	}
	if !state.lastRedisRefresh.IsZero() && time.Since(state.lastRedisRefresh) < switchboardRedisRefreshMinEvery {
		state.mu.Unlock()
		return
	}
	state.refreshInFlight = true
	state.mu.Unlock()

	if !h.enqueueSideEffect(switchboardClientSideEffectJob{
		kind:  switchboardSideEffectRefresh,
		meta:  cloneSwitchboardClientMeta(meta),
		state: state,
	}) {
		state.mu.Lock()
		state.refreshInFlight = false
		state.mu.Unlock()
	}
}

// switchboardClientLogPubkey returns the shortened public key of the connection for log lines.
func switchboardClientLogPubkey(meta *SwitchboardClientMeta) string {
	if meta == nil {
		return ""
	}
	return logmask.Pubkey(meta.Pubkey)
}

// switchboardClientLogDeviceID returns the shortened device ID of the connection for log lines.
func switchboardClientLogDeviceID(meta *SwitchboardClientMeta) string {
	if meta == nil {
		return ""
	}
	return logmask.Pubkey(meta.DeviceID)
}

func cloneSwitchboardClientMeta(meta *SwitchboardClientMeta) *SwitchboardClientMeta {
	if meta == nil {
		return nil
	}
	return &SwitchboardClientMeta{
		Pubkey:      meta.Pubkey,
		DeviceID:    meta.DeviceID,
		Environment: meta.Environment,
	}
}

func (h *SwitchboardClientHandler) consumeSideEffectBucket(_ int, ch <-chan switchboardClientSideEffectJob) {
	for {
		select {
		case <-h.ctx.Done():
			return
		case job := <-ch:
			h.safeProcessSideEffect(job)
		}
	}
}

// sideEffectBucketIndex returns a stable bucket index for a given pubkey+deviceID,
// ensuring all side effects for the same connection are processed sequentially.
func (h *SwitchboardClientHandler) sideEffectBucketIndex(meta *SwitchboardClientMeta) int {
	hasher := fnv.New32a()
	hasher.Write([]byte(meta.Pubkey))
	hasher.Write([]byte(meta.DeviceID))
	return int(hasher.Sum32()) % len(h.sideEffectBuckets)
}

// sideEffectQueueLen returns the total number of pending jobs across all buckets.
func (h *SwitchboardClientHandler) sideEffectQueueLen() int {
	total := 0
	for _, ch := range h.sideEffectBuckets {
		total += len(ch)
	}
	return total
}

// sideEffectQueueCap returns the total capacity across all buckets.
func (h *SwitchboardClientHandler) sideEffectQueueCap() int {
	total := 0
	for _, ch := range h.sideEffectBuckets {
		total += cap(ch)
	}
	return total
}

func (h *SwitchboardClientHandler) safeProcessSideEffect(job switchboardClientSideEffectJob) {
	defer func() {
		if r := recover(); r != nil {
			log.RecoveredPanic("switchboard: side effect panic recovered", r,
				"kind", job.kind,
				"pubkey", switchboardClientLogPubkey(job.meta),
				"device_id", switchboardClientLogDeviceID(job.meta),
			)
		}
	}()
	h.processSideEffect(job)
}

func (h *SwitchboardClientHandler) logSideEffectStats() {
	ticker := time.NewTicker(switchboardRuntimeLogEvery)
	defer ticker.Stop()

	for {
		select {
		case <-h.ctx.Done():
			return
		case <-ticker.C:
		}
		h.presenceMu.Lock()
		pendingOffline := len(h.pendingOffline)
		lastPresenceSent := len(h.lastPresenceSent)
		h.compactPresenceMapsLocked()
		h.presenceMu.Unlock()

		total := h.presenceTotal.Swap(0)
		rateLimited := h.presenceRateLimited.Swap(0)
		dispatched := h.presenceDispatched.Swap(0)
		slow := h.presenceSlowCount.Swap(0)
		inFlight := h.presenceInFlight.Load()

		presenceQueueLen := len(h.presenceQueue)

		log.Infof(
			"switchboard client status: side effects queue_len=%d queue_cap=%d presence_queue_len=%d presence_queue_cap=%d pending_offline=%d last_presence_sent=%d presence_in_flight=%d presence_total=%d presence_dispatched=%d presence_rate_limited=%d presence_slow=%d",
			h.sideEffectQueueLen(),
			h.sideEffectQueueCap(),
			presenceQueueLen,
			cap(h.presenceQueue),
			pendingOffline,
			lastPresenceSent,
			inFlight,
			total,
			dispatched,
			rateLimited,
			slow,
		)

		h.checkPresenceAlerts(inFlight, total, dispatched, slow, presenceQueueLen)
	}
}

func (h *SwitchboardClientHandler) checkPresenceAlerts(inFlight, total, dispatched, slow int64, presenceQueueLen int) {
	if h.Hub == nil {
		return
	}
	cfg := h.Hub.Config
	slackCfg := cfg.Slack
	if slackCfg.AlertCooldownSeconds <= 0 {
		return
	}
	now := time.Now()
	if now.Sub(h.lastPresenceAlert) < time.Duration(slackCfg.AlertCooldownSeconds)*time.Second {
		return
	}

	var alerts []string

	// presence_in_flight keeps growing
	if slackCfg.AlertPresenceInFlightThreshold > 0 && inFlight > int64(slackCfg.AlertPresenceInFlightThreshold) {
		alerts = append(alerts, fmt.Sprintf(
			"presence_in_flight=%d (threshold=%d), goroutines may be stuck",
			inFlight, slackCfg.AlertPresenceInFlightThreshold,
		))
	}

	// presence dispatch stays at zero (traffic but no dispatch)
	if slackCfg.AlertPresenceDispatchZeroRuns > 0 && total > 50 && dispatched == 0 {
		h.dispatchZeroRuns++
		if h.dispatchZeroRuns >= slackCfg.AlertPresenceDispatchZeroRuns {
			alerts = append(alerts, fmt.Sprintf(
				"presence_dispatched=0 for %d consecutive periods (total=%d), dispatch may have stalled completely",
				h.dispatchZeroRuns, total,
			))
		}
	} else {
		h.dispatchZeroRuns = 0
	}

	// presence queue nearly full
	if slackCfg.AlertPresenceQueuePercent > 0 && presenceQueueLen > switchboardPresenceQueueCap*slackCfg.AlertPresenceQueuePercent/100 {
		alerts = append(alerts, fmt.Sprintf(
			"presence_queue_len=%d/%d (%.0f%%), close to capacity",
			presenceQueueLen, switchboardPresenceQueueCap,
			float64(presenceQueueLen)/float64(switchboardPresenceQueueCap)*100,
		))
	}

	// surge of slow dispatches
	if slackCfg.AlertPresenceSlowThreshold > 0 && slow > int64(slackCfg.AlertPresenceSlowThreshold) {
		alerts = append(alerts, fmt.Sprintf(
			"presence_slow=%d (threshold=%d), many dispatches took >500ms",
			slow, slackCfg.AlertPresenceSlowThreshold,
		))
	}

	if len(alerts) == 0 {
		return
	}

	h.lastPresenceAlert = now
	// sendAlert prefixes "[env=<Env>] " and logs a failed delivery once.
	h.Hub.sendAlert("switchboard-presence", fmt.Sprintf(
		"[ALERT] Switchboard presence abnormal\ninstance=%s\n\n%s",
		h.Hub.InstanceID,
		strings.Join(alerts, "\n"),
	))
}

func (h *SwitchboardClientHandler) enqueueSideEffect(job switchboardClientSideEffectJob) bool {
	idx := h.sideEffectBucketIndex(job.meta)
	ch := h.sideEffectBuckets[idx]
	timer := time.NewTimer(switchboardSideEffectEnqueue)
	defer timer.Stop()
	select {
	case ch <- job:
		return true
	case <-timer.C:
		// happens exactly when the instance is overloaded: rate-limited
		sideEffectInlineLog.Warnf(
			"switchboard: side effect enqueue timeout, executing inline kind=%s pubkey=%s device_id=%s bucket=%d bucket_len=%d",
			job.kind,
			switchboardClientLogPubkey(job.meta),
			switchboardClientLogDeviceID(job.meta),
			idx,
			len(ch),
		)
		// When the queue is full, execute synchronously so that critical side effects (register/remove/presence) are not lost.
		// The cost is blocking the gws callback goroutine, but this only happens in the abnormal queue-full case.
		// Note: inline execution bypasses the per-bucket ordering guarantee, but only in the abnormal case.
		h.safeProcessSideEffect(job)
		return true
	}
}

func (h *SwitchboardClientHandler) processSideEffect(job switchboardClientSideEffectJob) {
	switch job.kind {
	case switchboardSideEffectRegister:
		h.Hub.RegisterClientConnection(job.meta, job.userAgent)
		if job.state != nil {
			job.state.mu.Lock()
			job.state.lastRedisRefresh = time.Now()
			job.state.mu.Unlock()
		}
	case switchboardSideEffectRemove:
		h.Hub.RemoveClientConnection(job.meta)
	case switchboardSideEffectPresence:
		h.enqueuePresence(job.meta, job.event)
	case switchboardSideEffectRefresh:
		h.refreshClientConnection(job.meta)
		if job.state != nil {
			job.state.mu.Lock()
			job.state.refreshInFlight = false
			job.state.lastRedisRefresh = time.Now()
			job.state.mu.Unlock()
		}
	}
}

func (h *SwitchboardClientHandler) enqueuePresence(meta *SwitchboardClientMeta, event string) {
	select {
	case h.presenceQueue <- switchboardPresenceJob{meta: meta, event: event}:
	default:
		presenceInlineLog.Warnf(
			"switchboard: presence queue full, executing inline event=%s pubkey=%s device_id=%s queue_len=%d",
			event,
			switchboardClientLogPubkey(meta),
			switchboardClientLogDeviceID(meta),
			len(h.presenceQueue),
		)
		h.safeDispatchPresence(meta, event)
	}
}

func (h *SwitchboardClientHandler) consumePresenceQueue() {
	for {
		select {
		case <-h.ctx.Done():
			return
		case job := <-h.presenceQueue:
			h.safeDispatchPresence(job.meta, job.event)
		}
	}
}

func (h *SwitchboardClientHandler) syncClientOnline(pubkey string) {
	if pubkey == "" || h == nil || h.Hub == nil || h.Hub.Broadcaster == nil || h.Hub.Broadcaster.GroupRoomChatRepo == nil {
		return
	}
	h.Hub.Broadcaster.GroupRoomChatRepo.RecordUserOnline(apicontext.New(), pubkey)
}

func (h *SwitchboardClientHandler) syncClientOffline(pubkey string) {
	if pubkey == "" || h == nil || h.Hub == nil || h.Hub.Broadcaster == nil || h.Hub.Broadcaster.GroupRoomChatRepo == nil {
		return
	}
	h.Hub.Broadcaster.GroupRoomChatRepo.RecordUserOffline(apicontext.New(), pubkey)
}

func (h *SwitchboardClientHandler) safeDispatchPresence(meta *SwitchboardClientMeta, event string) {
	h.presenceInFlight.Add(1)
	h.presenceTotal.Add(1)
	start := time.Now()
	defer func() {
		h.presenceInFlight.Add(-1)
		elapsed := time.Since(start)
		if elapsed > 500*time.Millisecond {
			h.presenceSlowCount.Add(1) // counted in presence_slow; one line per interval
			presenceSlowLog.Warnf(
				"switchboard: slow presence dispatch event=%s pubkey=%s device_id=%s elapsed=%s",
				event,
				switchboardClientLogPubkey(meta),
				switchboardClientLogDeviceID(meta),
				elapsed,
			)
		}
		if r := recover(); r != nil {
			log.RecoveredPanic("switchboard: presence dispatch panic recovered", r,
				"event", event,
				"pubkey", switchboardClientLogPubkey(meta),
				"device_id", switchboardClientLogDeviceID(meta),
			)
		}
	}()
	h.dispatchPresence(meta, event)
}

func (h *SwitchboardClientHandler) dispatchPresence(meta *SwitchboardClientMeta, event string) {
	if meta == nil {
		return
	}
	metaCopy := &SwitchboardClientMeta{
		Pubkey:      meta.Pubkey,
		DeviceID:    meta.DeviceID,
		Environment: meta.Environment,
	}
	key := switchboardPresenceDeviceKey(metaCopy)
	switch event {
	case switchboardPresenceOnline:
		h.cancelPendingOffline(key)
		h.emitPresenceIfAllowed(metaCopy, event)
	case switchboardPresenceOffline:
		h.scheduleOfflinePresence(key, metaCopy)
	}
}

func (h *SwitchboardClientHandler) scheduleOfflinePresence(key string, meta *SwitchboardClientMeta) {
	h.presenceMu.Lock()
	if timer, ok := h.pendingOffline[key]; ok {
		timer.Stop()
		delete(h.pendingOffline, key)
	}
	timer := time.AfterFunc(switchboardPresenceOfflineDelay, func() {
		h.clearPendingOffline(key)
		h.emitPresenceIfAllowed(meta, switchboardPresenceOffline)
	})
	h.pendingOffline[key] = timer
	h.presenceMu.Unlock()
}

func (h *SwitchboardClientHandler) cancelPendingOffline(key string) {
	h.presenceMu.Lock()
	defer h.presenceMu.Unlock()
	if timer, ok := h.pendingOffline[key]; ok {
		timer.Stop()
		delete(h.pendingOffline, key)
	}
}

func (h *SwitchboardClientHandler) clearPendingOffline(key string) {
	h.presenceMu.Lock()
	defer h.presenceMu.Unlock()
	delete(h.pendingOffline, key)
}

func (h *SwitchboardClientHandler) emitPresenceIfAllowed(meta *SwitchboardClientMeta, event string) {
	if !h.allowPresence(meta, event) {
		h.presenceRateLimited.Add(1) // expected online / offline flapping; counted in presence_rate_limited
		log.Debugf("switchboard: presence rate limited event=%s pubkey=%s device_id=%s", event, logmask.Pubkey(meta.Pubkey), logmask.Pubkey(meta.DeviceID))
		return
	}
	switch event {
	case switchboardPresenceOnline:
		h.syncClientOnline(meta.Pubkey)
	case switchboardPresenceOffline:
		h.syncClientOffline(meta.Pubkey)
	}
	if payload := buildPresenceEvent(meta, event); payload != nil {
		h.Hub.DispatchPresence(payload)
		h.presenceDispatched.Add(1)
	}
}

func (h *SwitchboardClientHandler) allowPresence(meta *SwitchboardClientMeta, event string) bool {
	key := switchboardPresenceRateLimitKey(meta, event)
	now := time.Now()
	h.presenceMu.Lock()
	defer h.presenceMu.Unlock()
	h.pruneLastPresenceSentLocked(now)
	if last, ok := h.lastPresenceSent[key]; ok && now.Sub(last) < switchboardPresenceRateTTL {
		return false
	}
	h.lastPresenceSent[key] = now
	return true
}

func switchboardPresenceDeviceKey(meta *SwitchboardClientMeta) string {
	if meta == nil {
		return ""
	}
	pubkey := strings.TrimSpace(meta.Pubkey)
	deviceID := strings.TrimSpace(meta.DeviceID)
	if base, _, ok := splitDeviceTimestamp(deviceID); ok && base != "" {
		deviceID = base
	}
	return pubkey + ":" + deviceID
}

func switchboardPresenceRateLimitKey(meta *SwitchboardClientMeta, event string) string {
	return switchboardPresenceDeviceKey(meta) + ":" + strings.TrimSpace(event)
}

func (h *SwitchboardClientHandler) pruneLastPresenceSentLocked(now time.Time) {
	for key, last := range h.lastPresenceSent {
		if now.Sub(last) >= switchboardPresenceRateTTL {
			delete(h.lastPresenceSent, key)
		}
	}
}

// compactPresenceMapsLocked periodically rebuilds the maps to release bucket memory that Go maps never give back.
// A Go map does not shrink its internal hash table after delete; only dropping the whole map releases it.
// Must be called with presenceMu held.
func (h *SwitchboardClientHandler) compactPresenceMapsLocked() {
	if time.Since(h.lastMapRebuild) < switchboardMapRebuildInterval {
		return
	}
	h.lastMapRebuild = time.Now()

	newPresence := make(map[string]time.Time, len(h.lastPresenceSent))
	for k, v := range h.lastPresenceSent {
		newPresence[k] = v
	}
	h.lastPresenceSent = newPresence

	newPending := make(map[string]*time.Timer, len(h.pendingOffline))
	for k, v := range h.pendingOffline {
		newPending[k] = v
	}
	h.pendingOffline = newPending
}
