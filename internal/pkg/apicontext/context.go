package apicontext

import (
	"context"

	"github.com/MosaviOrg/Mosavi-Switchboard-Service/internal/pkg/log"
	"github.com/gin-gonic/gin"
	"github.com/google/uuid"
)

type ApiContext struct {
	context.Context
	TraceId       string
	ParentTraceId string
	CancelFunc    context.CancelFunc
}

func NewApiContext(c *gin.Context) *ApiContext {
	return &ApiContext{
		Context: context.Background(),
		TraceId: c.GetHeader("X-Request-ID"),
	}
}

func New() *ApiContext {
	ctx, cancel := context.WithCancel(context.Background())
	return &ApiContext{
		Context:    ctx,
		TraceId:    uuid.NewString(),
		CancelFunc: cancel,
	}
}

func (ctx *ApiContext) Trace() *ApiContext {
	traceId, err := uuid.NewUUID()
	if err != nil {
		log.Errorf("apicontext: trace id generation failed: %v", err)
	}
	return &ApiContext{
		TraceId:       traceId.String(),
		ParentTraceId: ctx.TraceId,
	}
}
