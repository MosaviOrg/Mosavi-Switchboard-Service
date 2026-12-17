package server

import (
	"context"
	"errors"
	"log/slog"
	"net/http"
	"time"

	"github.com/MosaviOrg/Mosavi-Switchboard-Service/internal/app"
	"github.com/MosaviOrg/Mosavi-Switchboard-Service/internal/config"
	"github.com/MosaviOrg/Mosavi-Switchboard-Service/internal/pkg/log"
	"github.com/MosaviOrg/Mosavi-Switchboard-Service/internal/pkg/logmask"
	"github.com/gin-gonic/gin"
	"go.uber.org/fx"
)

func Run() {
	app.New(fx.Invoke(run)).Run()
}

func run(lc fx.Lifecycle, app *gin.Engine, config config.Env) {
	srv := &http.Server{
		Addr:    config.Basic.HttpAddress,
		Handler: app,
		// net/http's own messages (malformed requests, accept errors) are about clients: DEBUG, through the
		// application logger (addresses removed).
		ErrorLog: slog.NewLogLogger(slog.Default().Handler(), slog.LevelDebug),
	}
	lc.Append(fx.Hook{
		OnStart: func(ctx context.Context) error {
			go func() {
				log.Infof("server: listening addr=%s", config.Basic.HttpAddress)
				if err := srv.ListenAndServe(); err != nil && !errors.Is(err, http.ErrServerClosed) {
					log.Fatalf("server: listen failed addr=%s: %s", config.Basic.HttpAddress, logmask.Error(err))
				}
			}()
			return nil
		},
		OnStop: func(ctx context.Context) error {
			log.Info("server: graceful shutdown started")
			ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			defer cancel()
			if err := srv.Shutdown(ctx); err != nil {
				log.Errorf("server: graceful shutdown failed: %s", logmask.Error(err))
				return err
			}
			log.Info("server: graceful shutdown completed")
			return nil
		},
	})
}
