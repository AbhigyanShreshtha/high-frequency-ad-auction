package config

import (
	"errors"
	"fmt"
	"os"
	"strconv"
	"strings"
	"time"
)

type Config struct {
	ListenAddress   string
	DatabaseURL     string
	KafkaBrokers    []string
	KafkaTopic      string
	KafkaClientID   string
	KafkaTLS        bool
	MaxBidders      int
	MaxInFlight     int
	DefaultTMax     time.Duration
	MinTMax         time.Duration
	MaxTMax         time.Duration
	KafkaReserve    time.Duration
	SnapshotRefresh time.Duration
	SnapshotJitter  time.Duration
	SnapshotMaxAge  time.Duration
	ShutdownTimeout time.Duration
}

func Load() (Config, error) {
	c := Config{
		ListenAddress: env("LISTEN_ADDRESS", ":8080"), DatabaseURL: os.Getenv("DATABASE_URL"),
		KafkaBrokers: split(env("KAFKA_BROKERS", "localhost:9092")), KafkaTopic: env("KAFKA_TOPIC", "auction.completed.v1"),
		KafkaClientID: env("KAFKA_CLIENT_ID", "auction-service"), KafkaTLS: boolEnv("KAFKA_TLS", false),
		MaxBidders: intEnv("MAX_BIDDERS", 20), MaxInFlight: intEnv("MAX_IN_FLIGHT_AUCTIONS", 1000),
		DefaultTMax: durationEnv("DEFAULT_TMAX", 100*time.Millisecond), MinTMax: durationEnv("MIN_TMAX", 20*time.Millisecond),
		MaxTMax: durationEnv("MAX_TMAX", 200*time.Millisecond), KafkaReserve: durationEnv("KAFKA_RESERVE", 10*time.Millisecond),
		SnapshotRefresh: durationEnv("SNAPSHOT_REFRESH", 60*time.Second), SnapshotJitter: durationEnv("SNAPSHOT_JITTER", 10*time.Second),
		SnapshotMaxAge: durationEnv("SNAPSHOT_MAX_AGE", 15*time.Minute), ShutdownTimeout: durationEnv("SHUTDOWN_TIMEOUT", 2*time.Second),
	}
	if c.DatabaseURL == "" {
		return Config{}, errors.New("DATABASE_URL is required")
	}
	if len(c.KafkaBrokers) == 0 {
		return Config{}, errors.New("KAFKA_BROKERS is required")
	}
	if c.MinTMax <= 0 || c.DefaultTMax < c.MinTMax || c.MaxTMax < c.DefaultTMax {
		return Config{}, errors.New("invalid tmax bounds")
	}
	if c.KafkaReserve >= c.MinTMax {
		return Config{}, errors.New("KAFKA_RESERVE must be less than MIN_TMAX")
	}
	return c, nil
}

func env(key, fallback string) string {
	if value := os.Getenv(key); value != "" {
		return value
	}
	return fallback
}
func split(value string) []string {
	var result []string
	for _, item := range strings.Split(value, ",") {
		if item = strings.TrimSpace(item); item != "" {
			result = append(result, item)
		}
	}
	return result
}
func intEnv(key string, fallback int) int {
	value := os.Getenv(key)
	if value == "" {
		return fallback
	}
	parsed, err := strconv.Atoi(value)
	if err != nil {
		panic(fmt.Sprintf("invalid %s: %v", key, err))
	}
	return parsed
}
func boolEnv(key string, fallback bool) bool {
	value := os.Getenv(key)
	if value == "" {
		return fallback
	}
	parsed, err := strconv.ParseBool(value)
	if err != nil {
		panic(fmt.Sprintf("invalid %s: %v", key, err))
	}
	return parsed
}
func durationEnv(key string, fallback time.Duration) time.Duration {
	value := os.Getenv(key)
	if value == "" {
		return fallback
	}
	parsed, err := time.ParseDuration(value)
	if err != nil {
		panic(fmt.Sprintf("invalid %s: %v", key, err))
	}
	return parsed
}
