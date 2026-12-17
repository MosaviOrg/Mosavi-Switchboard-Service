package service

import (
	"errors"
	"fmt"
	"strconv"

	"github.com/MosaviOrg/Mosavi-Switchboard-Service/internal/pkg/log"
	"github.com/MosaviOrg/Mosavi-Switchboard-Service/internal/pkg/logmask"
	"github.com/lxzan/gws"
)

// Rate limits for lines that would otherwise repeat once per message, connection or retry exactly when a dependency is
// down or the instance is overloaded. The matching counters are in the 30 s status lines.
var (
	redisRegisterLog    = log.NewLimiter(switchboardRuntimeLogEvery)
	redisRefreshLog     = log.NewLimiter(switchboardRuntimeLogEvery)
	redisRemoveLog      = log.NewLimiter(switchboardRuntimeLogEvery)
	redisLookupLog      = log.NewLimiter(switchboardRuntimeLogEvery)
	serviceSendLog      = log.NewLimiter(switchboardRuntimeLogEvery)
	presenceSendLog     = log.NewLimiter(switchboardRuntimeLogEvery)
	callSignalSendLog   = log.NewLimiter(switchboardRuntimeLogEvery)
	dispatchEnqueueLog  = log.NewLimiter(switchboardRuntimeLogEvery)
	sideEffectInlineLog = log.NewLimiter(switchboardRuntimeLogEvery)
	presenceInlineLog   = log.NewLimiter(switchboardRuntimeLogEvery)
	presenceSlowLog     = log.NewLimiter(switchboardRuntimeLogEvery)
	holderQueueFullLog  = log.NewLimiter(switchboardRuntimeLogEvery)
	holderBadForwardLog = log.NewLimiter(switchboardRuntimeLogEvery)
)

// closeReason is the close error of a client connection for a log line: the close code when the client sent a close
// frame (its reason text is client data and is not logged), otherwise the error without socket addresses.
func closeReason(err error) string {
	if err == nil {
		return ""
	}
	var ce *gws.CloseError
	if errors.As(err, &ce) {
		return "close code=" + strconv.Itoa(int(ce.Code))
	}
	return logmask.Error(err)
}

// readLoop runs the connection's read loop. The callbacks recover their own panics (recoveringEvent); this only catches
// a panic in gws itself, so that it ends this connection and not the process.
func readLoop(ws *gws.Conn) {
	defer func() {
		if r := recover(); r != nil {
			meta, _ := switchboardClientMeta(ws)
			log.RecoveredPanic("switchboard: websocket read loop panic recovered, connection closed", r,
				"pubkey", switchboardClientLogPubkey(meta), "device_id", switchboardClientLogDeviceID(meta))
			_ = ws.NetConn().Close()
		}
	}()
	ws.ReadLoop()
}

// recoveringEvent wraps the client handler: a panic in a gws callback is logged at ERROR with its stack and closes
// only the connection it happened on (close code 1011); OnClose then cleans the connection up as usual. gws calls the
// callbacks on the connection's read goroutine, where an unrecovered panic would end the process and drop every
// connection.
type recoveringEvent struct{ inner gws.Event }

func (e recoveringEvent) OnOpen(ws *gws.Conn) {
	defer recoverCallback(ws, "OnOpen")
	e.inner.OnOpen(ws)
}

func (e recoveringEvent) OnClose(ws *gws.Conn, err error) {
	defer recoverCallback(ws, "OnClose")
	e.inner.OnClose(ws, err)
}

func (e recoveringEvent) OnPing(ws *gws.Conn, payload []byte) {
	defer recoverCallback(ws, "OnPing")
	e.inner.OnPing(ws, payload)
}

func (e recoveringEvent) OnPong(ws *gws.Conn, payload []byte) {
	defer recoverCallback(ws, "OnPong")
	e.inner.OnPong(ws, payload)
}

func (e recoveringEvent) OnMessage(ws *gws.Conn, message *gws.Message) {
	defer recoverCallback(ws, "OnMessage")
	e.inner.OnMessage(ws, message)
}

// recoverCallback must be deferred directly by the callback (recover only works there).
func recoverCallback(ws *gws.Conn, callback string) {
	r := recover()
	if r == nil {
		return
	}
	meta, _ := switchboardClientMeta(ws)
	log.RecoveredPanic("switchboard: websocket callback panic recovered, closing the connection", r,
		"callback", callback,
		"pubkey", switchboardClientLogPubkey(meta),
		"device_id", switchboardClientLogDeviceID(meta),
	)
	_ = ws.WriteClose(1011, nil)
}

// gwsRecovery is gws's own recovery hook for the message callback (gws's default does not call recover). The handler
// is wrapped by recoveringEvent, so this is a second line of defence that logs the panic and keeps the process alive.
func gwsRecovery(_ gws.Logger) {
	if r := recover(); r != nil {
		log.RecoveredPanic("switchboard: websocket message callback panic recovered", r)
	}
}

// gwsLogger sends gws's own error lines to the application logger (gws writes to the standard log otherwise).
type gwsLogger struct{}

func (gwsLogger) Error(v ...any) {
	log.Errorf("switchboard: websocket library error: %s", logmask.Text(fmt.Sprint(v...)))
}
