package app

import (
	"github.com/MosaviOrg/Mosavi-Switchboard-Service/internal/config"
	"github.com/MosaviOrg/Mosavi-Switchboard-Service/internal/controller"
	"github.com/MosaviOrg/Mosavi-Switchboard-Service/internal/cron"
	"github.com/MosaviOrg/Mosavi-Switchboard-Service/internal/infra"
	"github.com/MosaviOrg/Mosavi-Switchboard-Service/internal/pkg/log"
	"github.com/MosaviOrg/Mosavi-Switchboard-Service/internal/repo"
	"github.com/MosaviOrg/Mosavi-Switchboard-Service/internal/server"
	"github.com/MosaviOrg/Mosavi-Switchboard-Service/internal/service"
	"go.uber.org/fx"
	"go.uber.org/fx/fxevent"
	"go.uber.org/zap/zapcore"
)

func New(additionalOpts ...fx.Option) *fx.App {
	envConfig := config.NewEnv() // also configures the logger
	baseOpts := []fx.Option{
		// fx events (provide / invoke / start hooks) through the application logger: DEBUG, failures at ERROR.
		fx.WithLogger(func() fxevent.Logger {
			l := &fxevent.ZapLogger{Logger: log.Zap()}
			l.UseLogLevel(zapcore.DebugLevel)
			l.UseErrorLevel(zapcore.ErrorLevel)
			return l
		}),
		fx.Supply(envConfig),
		service.Module(),
		controller.Module(),
		server.Module(),
		infra.Module(),
		repo.Module(),
		cron.Module(),
	}

	return fx.New(append(baseOpts, additionalOpts...)...)
}
