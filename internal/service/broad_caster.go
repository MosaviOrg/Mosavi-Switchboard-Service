package service

import (
	"strings"
	"time"

	"github.com/MosaviOrg/Mosavi-Switchboard-Service/internal/config"
	"github.com/MosaviOrg/Mosavi-Switchboard-Service/internal/pkg/log"
	"github.com/MosaviOrg/Mosavi-Switchboard-Service/internal/pkg/logmask"
	"github.com/MosaviOrg/Mosavi-Switchboard-Service/internal/repo"
	"github.com/lxzan/gws"
)

type Broadcaster struct {
	Connections       *gws.ConcurrentMap[string, *gws.ConcurrentMap[string, *gws.Conn]]
	GroupRoomChatRepo *repo.GroupRoomChatRepo
	Config            config.Env
}

func NewBroadcaster(config config.Env, groupRoomChatRepo *repo.GroupRoomChatRepo) *Broadcaster {
	broadcaster := &Broadcaster{
		Connections:       gws.NewConcurrentMap[string, *gws.ConcurrentMap[string, *gws.Conn]](512),
		GroupRoomChatRepo: groupRoomChatRepo,
		Config:            config,
	}
	return broadcaster
}

// AddConnection adds a WebSocket connection
func (b *Broadcaster) AddConnection(pubkey, deviceId string, conn *gws.Conn) {
	if deviceId == "" {
		deviceId = pubkey
	}
	log.Debugf("[AddConnection] AddConnection pubkey: %v, deviceId: %v", logmask.Pubkey(pubkey), logmask.Pubkey(deviceId))

	// Lock manually through GetSharding so that load-or-store is atomic,
	// preventing two goroutines from creating innerConns for the same pubkey at the same time and losing a connection.
	shard := b.Connections.GetSharding(pubkey)
	shard.Lock()
	innerConns, ok := shard.Load(pubkey)
	if !ok {
		innerConns = gws.NewConcurrentMap[string, *gws.Conn](1)
		shard.Store(pubkey, innerConns)
	}
	shard.Unlock()

	innerConns.Store(deviceId, conn)
}

// RemoveConnection removes a WebSocket connection
func (b *Broadcaster) RemoveConnection(pubkey, deviceId string) {
	if deviceId == "" {
		deviceId = pubkey
	}
	if innerConns, ok := b.Connections.Load(pubkey); ok {
		innerConns.Delete(deviceId)
		log.Debugf("[RemoveConnection] RemoveConnection pubkey: %v, deviceId: %v", logmask.Pubkey(pubkey), logmask.Pubkey(deviceId))
		if innerConns.Len() == 0 {
			b.Connections.Delete(pubkey)
			log.Debugf("[RemoveConnection] RemoveConnection pubkey: %v", logmask.Pubkey(pubkey))
		}
	}
}

func (b *Broadcaster) PubkeyCount() int {
	return b.Connections.Len()
}

func (b *Broadcaster) ConnectionCount() int {
	total := 0
	b.Connections.Range(func(_ string, innerConns *gws.ConcurrentMap[string, *gws.Conn]) bool {
		if innerConns != nil {
			total += innerConns.Len()
		}
		return true
	})
	return total
}

func (b *Broadcaster) HasFreshSameDeviceConn(pubkey, deviceId string) (string, time.Time, bool) {
	if deviceId == "" {
		return "", time.Time{}, false
	}
	parts := strings.SplitN(deviceId, "_", 2)
	if len(parts) != 2 {
		log.Warnf("[NearestNewerConn] invalid deviceId format: %s", logmask.Pubkey(deviceId))
		return "", time.Time{}, false
	}
	curBase := parts[0]
	currentTS, err := time.Parse(time.RFC3339Nano, parts[1])
	if err != nil {
		log.Warnf("[NearestNewerConn] cannot parse timestamp %s: %v", parts[1], err)
		return "", time.Time{}, false
	}

	deviceIds := b.GetDeviceIds(pubkey)
	if len(deviceIds) == 0 {
		return "", time.Time{}, false
	}

	var (
		bestID string
		bestTS time.Time
		found  bool
	)

	for _, id := range deviceIds {
		pi := strings.SplitN(id, "_", 2)
		if len(pi) != 2 {
			continue // compatible with the old format
		}
		if pi[0] != curBase {
			continue // only the same physical device prefix
		}
		ts, err := time.Parse(time.RFC3339Nano, pi[1])
		if err != nil {
			continue
		}
		// only consider ones newer than currentTS
		if ts.After(currentTS) {
			if !found || ts.Before(bestTS) {
				bestTS, bestID, found = ts, id, true
			}
		}
	}

	if found {
		log.Debugf("[NearestNewerConn] pubkey=%s current=%s nearestNewer=%s (%s)",
			logmask.Pubkey(pubkey), logmask.Pubkey(deviceId), logmask.Pubkey(bestID), bestTS.Format(time.RFC3339Nano))
		return bestID, bestTS, true
	}
	return "", time.Time{}, false
}

// GetDeviceIds returns all deviceIds of the given pubkey
func (b *Broadcaster) GetDeviceIds(pubkey string) []string {
	if innerConns, ok := b.Connections.Load(pubkey); ok {
		var deviceIds []string
		innerConns.Range(func(key string, conn *gws.Conn) bool {
			deviceIds = append(deviceIds, key)
			return true
		})
		log.Debugf("[GetDeviceIds] Get pubkey:%s DeviceIds: %v", logmask.Pubkey(pubkey), logmask.Pubkeys(deviceIds))
		return deviceIds
	}
	log.Debugf("[GetDeviceIds] Find pubkey: %s deviceIds empty", logmask.Pubkey(pubkey))
	return nil
}

// GetConnectionByPubkey returns all WebSocket connections of the given pubkey
func (b *Broadcaster) GetConnectionByPubkey(pubkey string) []*gws.Conn {
	var connections []*gws.Conn
	if innerConns, ok := b.Connections.Load(pubkey); ok {
		innerConns.Range(func(key string, value *gws.Conn) bool {
			connections = append(connections, value)
			return true
		})
	}
	return connections
}
