package config

import "github.com/Akkato47/go-kafka-example/internal/core/common/env"

type Config struct {
	AppPort      string
	DbHost       string
	DbPort       string
	DbUser       string
	DbPassword   string
	DbName       string
	DbSslMode    string
	KafkaBrokers []string
	KafkaTopic   string
	KafkaGroupID string
}

func NewConfig() *Config {
	return &Config{
		AppPort:      env.GetString("APP_PORT", "8000"),
		DbHost:       env.GetString("POSTGRES_HOST", "localhost"),
		DbPort:       env.GetString("POSTGRES_PORT", "5432"),
		DbUser:       env.GetString("POSTGRES_USER", "postgres"),
		DbPassword:   env.GetString("POSTGRES_PASSWORD", "postgres"),
		DbName:       env.GetString("POSTGRES_NAME", "kafka_events"),
		DbSslMode:    env.GetString("POSTGRES_SSL_MODE", "disable"),
		KafkaBrokers: env.GetStrings("KAFKA_BROKERS", []string{"localhost:9092"}),
		KafkaTopic:   env.GetString("KAFKA_TOPIC", "user-events"),
		KafkaGroupID: env.GetString("KAFKA_GROUP_ID", "events-consumer-group"),
	}
}
