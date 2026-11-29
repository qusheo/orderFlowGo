package transport

import (
	"context"
	"errors"
	"log"
	"net/http"
	"time"

	"orderflow/internal/config"
)

// NewHTTPServer задаёт лимиты ожидания HTTP-запросов
func NewHTTPServer(addr string, handler http.Handler) *http.Server {
	return &http.Server{Addr: addr, Handler: http.TimeoutHandler(handler, config.RequestTimeout, `{"error":"timeout"}`), ReadHeaderTimeout: 5 * time.Second, ReadTimeout: config.RequestTimeout, WriteTimeout: config.RequestTimeout + time.Second}
}

// ServeHTTP запускает HTTP-сервер и отменяет общий контекст при ошибке запуска
func ServeHTTP(server *http.Server, stop context.CancelFunc) {
	if err := server.ListenAndServe(); err != nil && !errors.Is(err, http.ErrServerClosed) {
		log.Printf("http: %v", err)
		stop()
	}
}

// ShutdownHTTP завершает сервер с ограничением времени ожидания активных запросов
func ShutdownHTTP(server *http.Server) {
	ctx, cancel := context.WithTimeout(context.Background(), config.ShutdownTimeout)
	defer cancel()
	if err := server.Shutdown(ctx); err != nil {
		_ = server.Close()
	}
}
