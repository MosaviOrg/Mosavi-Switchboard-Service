package controller

import (
	"net/http"

	"github.com/MosaviOrg/Mosavi-Switchboard-Service/internal/service"
	"github.com/gin-gonic/gin"
	"go.uber.org/fx"
)

type WsController struct {
	fx.In

	ClientSwitchboard *service.SwitchboardClientServer
	ChatRoute         *gin.RouterGroup `name:"chat-call"`
}

// RegisterWebSocket  WebSocket Connection
func RegisterWebSocket(c WsController) {
	c.ChatRoute.GET("/ws", gin.WrapF(c.HandleClientWebSocket))
}

func (c *WsController) HandleClientWebSocket(w http.ResponseWriter, r *http.Request) {
	if c.ClientSwitchboard == nil {
		http.Error(w, "WebSocket service not initialized", http.StatusInternalServerError)
		return
	}
	c.ClientSwitchboard.ServeHTTP(w, r)
}
