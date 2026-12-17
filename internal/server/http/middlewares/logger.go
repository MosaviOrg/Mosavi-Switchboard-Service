package middlewares

import (
	"time"

	"github.com/MosaviOrg/Mosavi-Switchboard-Service/internal/pkg/log"
	"github.com/gin-gonic/gin"
)

// slowRequest is the duration above which a request is logged at INFO instead of DEBUG.
const slowRequest = time.Second

// healthPaths are polled by load balancers every few seconds; they are not logged.
var healthPaths = map[string]bool{"/health": true, "/chat-call/health": true}

// wsPath is the WebSocket upgrade: a refused handshake (client headers) is answered with 500 and already logged and
// counted by the WebSocket server, so its access line stays at DEBUG.
const wsPath = "/chat-call/ws"

// Logger writes one access line per request through the application logger: DEBUG, or INFO for a 5xx answer (other
// than a refused WebSocket handshake) or a request slower than one second. Health checks are not logged. Path only:
// the query string, the client IP and the user agent are not logged.
func Logger() gin.HandlerFunc {
	return func(c *gin.Context) {
		start := time.Now()

		c.Next()

		path := c.Request.URL.Path
		if healthPaths[path] {
			return
		}
		duration := time.Since(start)
		status := c.Writer.Status()
		kv := []interface{}{
			"status", status,
			"method", c.Request.Method,
			"path", path,
			"elapsed", duration,
			"content_length", c.Request.ContentLength,
		}
		if errs := c.Errors.ByType(gin.ErrorTypePrivate).String(); errs != "" {
			kv = append(kv, "errors", errs)
		}
		if (status >= 500 && path != wsPath) || duration > slowRequest {
			log.Infow("request", kv...)
			return
		}
		log.Debugw("request", kv...)
	}
}
