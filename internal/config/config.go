package config

import (
	"os"
	"time"
)

const (
	StartupTimeout  = 30 * time.Second
	ShutdownTimeout = 10 * time.Second
	RequestTimeout  = 10 * time.Second
	GRPCTimeout     = 3 * time.Second
)

// Env возвращает значение переменной окружения или значение по умолчанию
func Env(key, fallback string) string {
	if value := os.Getenv(key); value != "" {
		return value
	}
	return fallback
}
