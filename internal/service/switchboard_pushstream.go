package service

// Switchboard side of the push shard streams:
//   - tells connections via ws-gateway apart from connections made directly to this instance (the gateway sets switchboardViaHeader when it dials Switchboard);
//   - direct-client holder: Switchboard acts as a "holder that claims no shards": it registers direct connections in the gateway registry, receives forwards from the shard owner and delivers them
//     (connections via the gateway are delivered by the gateway; Switchboard does not register them, to avoid duplicates);
//   - call signals: call-signal messages between clients are written to the shard streams.

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/MosaviOrg/Mosavi-Go-Common/pushstream"
	"github.com/MosaviOrg/Mosavi-Go-Common/shardlease"
	"github.com/MosaviOrg/Mosavi-Switchboard-Service/internal/pkg/log"
	"github.com/MosaviOrg/Mosavi-Switchboard-Service/internal/pkg/logmask"
	"github.com/lxzan/gws"
	"github.com/redis/go-redis/v9"
)

const (
	// switchboardViaHeader / switchboardViaGateway: marker header that ws-gateway sets when it dials Switchboard (the same value as in ws-gateway).
	switchboardViaHeader  = "X-Mosavi-Via"
	switchboardViaGateway = "ws-gateway"

	// Holder delivery is assigned to a fixed worker by pubkey: ordered per user, and a stuck connection only slows down users of the same worker.
	pushHolderWorkers  = 64
	pushHolderQueueCap = 256
	pushHolderLeaseTTL = 15 * time.Second // registry refreshed every 2x, expires after 6x (same as the gateway)
)

// pushHolder is the runtime state of the direct-client holder.
type pushHolder struct {
	registry *pushstream.Registry
	ps       *redis.PubSub
	queues   []chan pushstream.Message
	wg       sync.WaitGroup

	fwdIn       atomic.Int64
	delivered   atomic.Int64
	dropped     atomic.Int64
	writeFailed atomic.Int64 // forwarded pushes whose write to a direct client failed
}

// pushHolderName is the holder name of this instance in the gateway registry (Pub/Sub is not per database, so it must be globally unique).
func (h *SwitchboardHub) pushHolderName() string { return "sb-" + h.InstanceID }

// startPushStream starts registry maintenance, forward receiving and the delivery workers of the direct-client holder (non-blocking; retries by itself while Redis is unavailable).
func (h *SwitchboardHub) startPushStream(ctx context.Context) {
	if h.Redis == nil || h.Redis.Client == nil {
		return
	}
	p := &pushHolder{queues: make([]chan pushstream.Message, pushHolderWorkers)}
	p.registry = pushstream.NewRegistry(h.Redis.Client, h.pushHolderName(), pushHolderLeaseTTL,
		func(pk string) bool { return len(h.directConnsOf(pk)) > 0 },
		func(error) { h.Redis.FailTotal.Add(1) })
	p.ps = h.Redis.Client.Subscribe(context.Background()) // no channel yet: sends no command
	for i := range p.queues {
		q := make(chan pushstream.Message, pushHolderQueueCap)
		p.queues[i] = q
		p.wg.Add(1)
		go func() {
			defer p.wg.Done()
			for m := range q {
				h.deliverDirect(p, m)
			}
		}()
	}
	p.wg.Add(2)
	go func() { defer p.wg.Done(); p.registry.Run(ctx) }()
	go func() {
		defer p.wg.Done()
		defer func() {
			for _, q := range p.queues {
				close(q)
			}
		}()
		if err := p.ps.Subscribe(ctx, pushstream.ForwardChannel(h.pushHolderName())); err != nil {
			// degraded until Redis is back: go-redis subscribes again when it reconnects
			log.Warnf("switchboard push: subscribe failed (resubscribes on reconnect): %s", logmask.Error(err))
		}
		for msg := range p.ps.Channel(redis.WithChannelSize(1000)) {
			m, _, err := pushstream.DecodeForward([]byte(msg.Payload))
			if err != nil {
				holderBadForwardLog.Warnf("switchboard push: drop bad forward: %s", logmask.Error(err))
				continue
			}
			p.fwdIn.Add(1)
			select {
			case p.queues[shardlease.ShardOf(m.TargetPubkey, pushHolderWorkers)] <- m:
			default:
				p.dropped.Add(1) // push_dropped in the status line; one line per interval
				holderQueueFullLog.Warnf("switchboard push: holder queue full, push dropped pubkey=%s", logmask.Pubkey(m.TargetPubkey))
			}
		}
	}()
	h.push = p
	log.Infof("switchboard push: direct-client holder %s started", h.pushHolderName())
}

// stopPushStream finishes after ctx was cancelled: closes the subscription (receive loop exits, delivery workers drain) and waits for the registry to delete this instance's entries.
func (h *SwitchboardHub) stopPushStream() {
	if h.push == nil {
		return
	}
	_ = h.push.ps.Close()
	done := make(chan struct{})
	go func() { h.push.wg.Wait(); close(done) }()
	select {
	case <-done:
	case <-time.After(5 * time.Second):
		log.Warnf("switchboard push: holder stop timed out")
	}
}

// directConnsOf returns the direct (not via the gateway) connections of pubkey on this instance.
func (h *SwitchboardHub) directConnsOf(pubkey string) []*gws.Conn {
	if h.Broadcaster == nil {
		return nil
	}
	var out []*gws.Conn
	for _, c := range h.Broadcaster.GetConnectionByPubkey(pubkey) {
		if meta, ok := switchboardClientMeta(c); ok && !meta.ViaGateway {
			out = append(out, c)
		}
	}
	return out
}

// deliverDirect delivers one forwarded push to the direct connections of this instance: the device rule is the same as in the gateway
// (shared pushstream code), and every matching connection receives the same frame, whatever client version it runs.
func (h *SwitchboardHub) deliverDirect(p *pushHolder, m pushstream.Message) {
	frame := []byte(m.Payload)
	if len(frame) == 0 {
		return
	}
	for _, c := range h.directConnsOf(m.TargetPubkey) {
		meta, _ := switchboardClientMeta(c)
		base, _, _ := strings.Cut(meta.DeviceID, "_") // Switchboard device ID = {Device-Id header}_{timestamp}
		if !m.ForDevice(base) {
			continue
		}
		if err := c.WriteMessage(gws.OpcodeText, frame); err != nil {
			// the client's network: DEBUG, counted in push_write_failed
			p.writeFailed.Add(1)
			if !errors.Is(err, gws.ErrConnClosed) {
				log.Debugf("switchboard push: write to direct client failed pubkey=%s: %s", logmask.Pubkey(m.TargetPubkey), logmask.Error(err))
			}
			continue
		}
		p.delivered.Add(1)
	}
}

// touchDirect refreshes the registry when a direct connection is added or removed (connections via the gateway are registered by the gateway).
func (h *SwitchboardHub) touchDirect(meta *SwitchboardClientMeta) {
	if meta.ViaGateway {
		return
	}
	if h.push != nil {
		h.push.registry.Touch(meta.Pubkey)
	}
}

// sendCallSignalViaStream writes one call-signal to the shard stream: recipients via the gateway are delivered by the gateway, direct ones by the Switchboard holders.
// The signal comes from another client, so it is droppable: a signal that does not fit the recipient's write queue is
// dropped and never closes the recipient's connection (a critical frame would, and any user can send signals).
func (h *SwitchboardHub) sendCallSignalViaStream(recipientPubkey, recipientDeviceID string, wrapped []byte) {
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	if _, err := pushstream.Send(ctx, h.Redis.Client, pushstream.Forward{
		Category: switchboardCallSignalCategory, Data: wrapped, Pubkeys: []string{recipientPubkey},
		DeviceID: recipientDeviceID, Priority: pushstream.PriorityDroppable,
	}); err != nil {
		callSignalSendLog.Errorf("switchboard hub: call-signal via stream failed to=%s: %s", logmask.Pubkey(recipientPubkey), logmask.Error(err))
	}
}

// pushStatsLog returns the shard stream counters appended to the runtime stats line (including Direction A sends through svcstream).
func (h *SwitchboardHub) pushStatsLog() string {
	var fwdIn, delivered, dropped, writeFailed, svcSend, svcFail, svcNoService int64
	if h.push != nil {
		fwdIn, delivered, dropped = h.push.fwdIn.Swap(0), h.push.delivered.Swap(0), h.push.dropped.Swap(0)
		writeFailed = h.push.writeFailed.Swap(0)
	}
	if h.Services != nil {
		svcSend, svcFail, svcNoService = h.Services.StreamSendTotal.Swap(0), h.Services.StreamSendFail.Swap(0), h.Services.NoService.Swap(0)
	}
	// new fields are only appended at the end
	return fmt.Sprintf("client_conns_direct=%d push_fwd_in=%d push_delivered=%d push_dropped=%d svc_stream_send=%d svc_stream_fail=%d svc_stream_no_service=%d client_frames_throttled=%d call_signal_dropped=%d client_upgrade_failed=%d client_frames_invalid=%d push_write_failed=%d",
		h.directConns.Load(), fwdIn, delivered, dropped, svcSend, svcFail, svcNoService, h.framesThrottled.Swap(0), h.callSignalDropped.Swap(0),
		h.upgradeFailed.Swap(0), h.clientFramesInvalid.Swap(0), writeFailed)
}
