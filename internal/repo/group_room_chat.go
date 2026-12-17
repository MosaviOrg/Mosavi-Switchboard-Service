package repo

import (
	"fmt"
	"strconv"
	"time"

	"context"

	"github.com/MosaviOrg/Mosavi-Switchboard-Service/internal/config"
	"github.com/MosaviOrg/Mosavi-Switchboard-Service/internal/infra"
	"github.com/MosaviOrg/Mosavi-Switchboard-Service/internal/pkg/apicontext"
	"github.com/MosaviOrg/Mosavi-Switchboard-Service/internal/pkg/log"
	"github.com/MosaviOrg/Mosavi-Switchboard-Service/internal/pkg/logmask"
)

// loginStatusFailLog bounds the login-status write failures: during a Redis outage every presence event fails.
var loginStatusFailLog = log.NewLimiter(30 * time.Second)

type GroupRoomChatRepo struct {
	redis        *infra.Redis
	momentsRedis *infra.MomentsRedis
	config       config.Env
}

func NewGroupRoomChatRepo(redis *infra.Redis, momentsRedis *infra.MomentsRedis, config config.Env) *GroupRoomChatRepo {
	return &GroupRoomChatRepo{redis: redis, momentsRedis: momentsRedis, config: config}
}

// RecordUserOnline stores the online time
func (r *GroupRoomChatRepo) RecordUserOnline(ctx *apicontext.ApiContext, pubkey string) {
	ctx.Trace()
	key := fmt.Sprintf("user:login_status:%s", pubkey)
	now := time.Now().UnixMilli()

	err := r.momentsRedis.Client.HSet(context.Background(), key, "online", strconv.FormatInt(now, 10)).Err()
	if err != nil {
		loginStatusFailLog.Errorf("repo: set online time failed pubkey=%s: %s", logmask.Pubkey(pubkey), logmask.Error(err))
		return
	}

	// Expire after 48 hours so that keys do not pile up
	_ = r.momentsRedis.Client.Expire(context.Background(), key, 48*time.Hour).Err()
	return
}

// RecordUserOffline stores the offline time
func (r *GroupRoomChatRepo) RecordUserOffline(ctx *apicontext.ApiContext, pubkey string) {
	ctx.Trace()
	key := fmt.Sprintf("user:login_status:%s", pubkey)
	now := time.Now().UnixMilli()

	err := r.momentsRedis.Client.HSet(context.Background(), key, "offline", strconv.FormatInt(now, 10)).Err()
	if err != nil {
		loginStatusFailLog.Errorf("repo: set offline time failed pubkey=%s: %s", logmask.Pubkey(pubkey), logmask.Error(err))
		return
	}

	// Expire after 48 hours
	_ = r.momentsRedis.Client.Expire(context.Background(), key, 48*time.Hour).Err()
	return
}
