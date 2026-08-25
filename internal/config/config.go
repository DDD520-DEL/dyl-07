package config

import (
	"os"
	"strconv"
)

// Config 服务配置。
type Config struct {
	Addr             string
	Nodes            int
	RetentionHours   int64
	PruneTTL         int64
}

// Load 从环境变量加载配置。
func Load() Config {
	return Config{
		Addr:           getenv("QUEUE_ADDR", ":8080"),
		Nodes:          int(getenvInt("QUEUE_NODES", 3)),
		RetentionHours: getenvInt("QUEUE_RETENTION_HOURS", 24),
		PruneTTL:       getenvInt("QUEUE_PRUNE_TTL", 120),
	}
}

func getenv(key, fallback string) string {
	if value := os.Getenv(key); value != "" {
		return value
	}
	return fallback
}

func getenvInt(key string, fallback int64) int64 {
	if value := os.Getenv(key); value != "" {
		if parsed, err := strconv.ParseInt(value, 10, 64); err == nil {
			return parsed
		}
	}
	return fallback
}
