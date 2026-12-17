package router

import (
	"github.com/gin-gonic/gin"
	"go.uber.org/fx"
)

type RouteGroups struct {
	fx.Out

	ChatCall *gin.RouterGroup `name:"chat-call"`
}

func CreateGroups(engine *gin.Engine) RouteGroups {
	return RouteGroups{
		ChatCall: engine.Group("/chat-call"),
	}
}
