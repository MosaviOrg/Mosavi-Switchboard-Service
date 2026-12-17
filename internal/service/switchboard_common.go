package service

import (
	"encoding/json"
	"fmt"
	"net/http"
	"strings"
	"time"

	"github.com/MosaviOrg/Mosavi-Switchboard-Service/internal/model/rum"
	"github.com/MosaviOrg/Mosavi-Switchboard-Service/internal/pkg/log"
	"github.com/MosaviOrg/Mosavi-Switchboard-Service/internal/pkg/useragent"
	"github.com/google/uuid"
	"github.com/lxzan/gws"
)

const (
	switchboardRoleClient = "client"

	switchboardSessionClientMetaKey  = "sb_client_meta"
	switchboardSessionClientStateKey = "sb_client_state"
	switchboardSessionClientUAKey    = "sb_client_ua"

	switchboardCallCategory    = "chat-call"
	switchboardMomentsCategory = "moments"
	switchboardChannelCategory = "channel-call"

	// call-signal: opaque pass-through channel for end-to-end encrypted DM call signalling. The server only fans out by recipient_pubkey;
	// it does not parse / encrypt / log the Data ciphertext and does not go through the services (Direction B, client->client).
	switchboardCallSignalCategory = "call-signal"

	switchboardKindClientMessage = "client_message"
	switchboardKindPresence      = "presence"

	switchboardLongPingInterval = 8 * time.Second
	switchboardLongPingWait     = 4 * time.Second
)

type SwitchboardClientMeta struct {
	Pubkey   string
	DeviceID string
	// Environment is parsed from the `Environment/<value>` field of the UA (only "pre"
	// and "" matter). Used for category routing (chat-call/moments/channel-call get the pre- prefix) and for presence
	// delivery isolation (sent only to downstream categories of the same environment).
	Environment string
	// ViaGateway: the connection was opened by ws-gateway on behalf of a client (handshake carries switchboardViaHeader). Shard stream pushes for these clients are delivered by the gateway;
	// Switchboard receives pushes only for directly connected clients (ViaGateway=false, e.g. older clients on /chat-call/ws).
	ViaGateway bool
}

// switchboardClientAuthorize extracts the client metadata from the request headers.
// No signature is verified here: the gateway in front verifies the request; this function only extracts metadata and checks its format.
func switchboardClientAuthorize(r *http.Request, session gws.SessionStorage) bool {
	pubkey := strings.TrimSpace(r.Header.Get("Pubkey"))
	deviceId := strings.TrimSpace(r.Header.Get("Device-Id"))

	// Malformed client headers are client errors: DEBUG (refused handshakes are counted as client_upgrade_failed).
	if len(pubkey) != 64 {
		log.Debugf("switchboard: client authorize failed: invalid pubkey length %d", len(pubkey))
		return false
	}
	if _, err := uuid.Parse(deviceId); err != nil {
		log.Debugf("switchboard: client authorize failed: invalid device_id: %v", err)
		return false
	}

	// Append a nanosecond timestamp suffix to tell repeated connections of the same device apart
	fullDeviceID := fmt.Sprintf("%s_%s", deviceId, time.Now().Format(time.RFC3339Nano))

	userAgent := r.Header.Get("User-Agent")
	meta := &SwitchboardClientMeta{
		Pubkey:      pubkey,
		DeviceID:    fullDeviceID,
		Environment: useragent.ExtractEnvironmentFromUA(userAgent),
		ViaGateway:  r.Header.Get(switchboardViaHeader) == switchboardViaGateway,
	}
	session.Store(switchboardSessionClientMetaKey, meta)
	session.Store(switchboardSessionClientUAKey, userAgent)
	return true
}

func switchboardClientMeta(ws *gws.Conn) (*SwitchboardClientMeta, bool) {
	raw, ok := ws.Session().Load(switchboardSessionClientMetaKey)
	if !ok {
		return nil, false
	}
	meta, ok := raw.(*SwitchboardClientMeta)
	return meta, ok
}

func switchboardClientUserAgent(ws *gws.Conn) string {
	raw, ok := ws.Session().Load(switchboardSessionClientUAKey)
	if !ok {
		return ""
	}
	if ua, ok := raw.(string); ok {
		return ua
	}
	return ""
}

func buildPresenceEvent(meta *SwitchboardClientMeta, event string) []byte {
	payload := rum.SwitchboardPresenceEvent{
		Type:        switchboardKindPresence,
		Event:       event,
		Pubkey:      meta.Pubkey,
		DeviceId:    meta.DeviceID,
		Environment: meta.Environment,
		Timestamp:   time.Now().Unix(),
	}
	buf, err := json.Marshal(payload)
	if err != nil {
		log.Errorf("switchboard hub: marshal presence event failed: %v", err)
		return nil
	}
	return buf
}

func splitDeviceTimestamp(deviceID string) (string, time.Time, bool) {
	parts := strings.SplitN(deviceID, "_", 2)
	if len(parts) != 2 {
		return "", time.Time{}, false
	}
	ts, err := time.Parse(time.RFC3339Nano, parts[1])
	if err != nil {
		return "", time.Time{}, false
	}
	return parts[0], ts, true
}

func unwrapCallPayload(data json.RawMessage) json.RawMessage {
	if len(data) == 0 {
		return data
	}
	var decoded string
	if err := json.Unmarshal(data, &decoded); err == nil {
		trimmed := strings.TrimSpace(decoded)
		if trimmed != "" && json.Valid([]byte(trimmed)) {
			return json.RawMessage(trimmed)
		}
	}
	return data
}
