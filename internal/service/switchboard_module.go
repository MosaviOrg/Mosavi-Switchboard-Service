package service

import (
	"context"

	"go.uber.org/fx"
)

func RegisterSwitchboardLifecycle(lc fx.Lifecycle, hub *SwitchboardHub, clientServer *SwitchboardClientServer) {
	lc.Append(fx.Hook{
		OnStart: func(ctx context.Context) error {
			hub.Start()
			return nil
		},
		OnStop: func(ctx context.Context) error {
			clientServer.Stop()
			hub.Stop()
			return nil
		},
	})
}
