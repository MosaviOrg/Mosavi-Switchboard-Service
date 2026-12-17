package http

import (
	"github.com/MosaviOrg/Mosavi-Switchboard-Service/internal/server/http/router"
	"go.uber.org/fx"
)

func Module() fx.Option {
	return fx.Module("http", fx.Provide(Create), router.Module())
}
