package main

import (
	"testing"

	"github.com/tsukisic/capgate/internal/config"
)

func TestValidateWorkerDepsFailFast(t *testing.T) {
	valid := config.Config{
		Redis: config.RedisConfig{URL: "redis://127.0.0.1:6379/0"},
		Kafka: config.KafkaConfig{Brokers: []string{"127.0.0.1:9092"}},
	}
	if err := validateWorkerDeps(valid); err != nil {
		t.Fatalf("expected valid config to pass, got %v", err)
	}

	missingRedis := valid
	missingRedis.Redis.URL = "   "
	if err := validateWorkerDeps(missingRedis); err == nil {
		t.Fatal("expected missing redis.url to fail fast")
	}

	missingKafka := valid
	missingKafka.Kafka.Brokers = nil
	if err := validateWorkerDeps(missingKafka); err == nil {
		t.Fatal("expected missing kafka.brokers to fail fast")
	}
}
