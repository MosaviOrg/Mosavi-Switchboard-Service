package http

import (
	"net/http"
	"time"

	"github.com/MosaviOrg/Mosavi-Switchboard-Service/internal/config"
	"github.com/MosaviOrg/Mosavi-Switchboard-Service/internal/pkg/log"
	"github.com/MosaviOrg/Mosavi-Switchboard-Service/internal/server/http/middlewares"
	"github.com/gin-contrib/cors"
	"github.com/gin-contrib/gzip"
	"github.com/gin-contrib/requestid"
	"github.com/gin-gonic/gin"
)

func Create(config config.Env) *gin.Engine {
	corsConfig := cors.New(cors.Config{
		AllowOrigins:     []string{"*"},
		AllowMethods:     []string{"GET", "POST", "PUT", "PATCH", "DELETE", "OPTIONS"},
		AllowHeaders:     []string{"Authorization", "Origin", "Content-Type", "Accept", "Pubkey", "X-Custom-Header"},
		ExposeHeaders:    []string{"Content-Length"},
		AllowCredentials: true,
		MaxAge:           12 * time.Hour,
	})

	gin.SetMode(config.Basic.Env)
	// gin.New instead of gin.Default: gin's access log prints the client IP and the query string, and its recovery
	// dumps the request headers. The recovery below logs the panic value and the stack only.
	engine := gin.New()
	engine.Use(gin.CustomRecoveryWithWriter(nil, func(c *gin.Context, recovered any) {
		log.RecoveredPanic("http: handler panic recovered", recovered, "method", c.Request.Method, "path", c.Request.URL.Path)
		c.AbortWithStatus(http.StatusInternalServerError)
	}))
	engine.Use(middlewares.Logger())
	engine.Use(corsConfig)
	engine.Use(requestid.New())
	engine.Use(gzip.Gzip(
		gzip.DefaultCompression,
		gzip.WithExcludedPaths([]string{
			"/chat-call/ws",
		}),
	))

	engine.GET("/health", func(c *gin.Context) {
		c.String(http.StatusOK, "ok")
	})

	engine.GET("/chat-call/health", func(c *gin.Context) {
		c.String(http.StatusOK, "ok")
	})

	if config.Basic.IsDebug() {
		engine.GET("/chat-call/docs", func(c *gin.Context) {
			// Disable caching
			c.Header("Cache-Control", "no-cache, no-store, must-revalidate")
			c.Header("Pragma", "no-cache")
			c.Header("Expires", "0")
			c.File("./docs/index.html")
		})
		engine.GET("/chat-call/docs/", func(c *gin.Context) {
			// Disable caching
			c.Header("Cache-Control", "no-cache, no-store, must-revalidate")
			c.Header("Pragma", "no-cache")
			c.Header("Expires", "0")
			c.File("./docs/index.html")
		})

		// Disable caching for the OpenAPI document too
		engine.GET("/chat-call/docs/openapi.yaml", func(c *gin.Context) {
			// Disable caching
			c.Header("Cache-Control", "no-cache, no-store, must-revalidate")
			c.Header("Pragma", "no-cache")
			c.Header("Expires", "0")
			c.File("./docs/openapi.yaml")
		})

		engine.StaticFile("/chat-call/docs/favicon.ico", "./docs/assets/favicon.png")
		engine.Static("/docs/assets", "./docs/assets")
	}

	return engine
}
