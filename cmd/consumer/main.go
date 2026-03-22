package main

import (
	"context"
	"encoding/json"
	"log"
	"log/slog"
	"os"
	"os/signal"
	"syscall"

	"github.com/Akkato47/go-kafka-example/internal/core/config"
	"github.com/Akkato47/go-kafka-example/internal/core/database"
	kafka "github.com/Akkato47/go-kafka-example/internal/core/kafka"
	"github.com/Akkato47/go-kafka-example/internal/features/events/domain"
	event_repository "github.com/Akkato47/go-kafka-example/internal/features/events/repository"
	event_services "github.com/Akkato47/go-kafka-example/internal/features/events/services"
)

func main() {
	rootCtx, stop := signal.NotifyContext(context.Background(), syscall.SIGTERM, syscall.SIGINT)
	defer stop()

	cfg := config.NewConfig()
	logger := slog.New(slog.NewTextHandler(os.Stdout, nil))
	slog.SetDefault(logger)

	pool, err := database.Connect(rootCtx, cfg)
	if err != nil {
		log.Fatal(err)
	}
	defer pool.Close()

	consumer := kafka.NewConsumer(cfg.KafkaBrokers, cfg.KafkaTopic, cfg.KafkaGroupID)
	defer consumer.Close()

	repo := event_repository.NewEventRepository(pool)
	processor := event_services.NewProcessorService(repo)

	logger.Info("consumer started, listening for events")

	for {
		msg, err := consumer.FetchMessage(rootCtx)
		if err != nil {
			if rootCtx.Err() != nil {
				break
			}
			logger.Error("fetch message error", "error", err)
			continue
		}

		var event domain.Event
		if err := json.Unmarshal(msg.Value, &event); err != nil {
			logger.Error("unmarshal event error", "error", err)
			_ = consumer.CommitMessages(rootCtx, msg)
			continue
		}

		if err := processor.Process(rootCtx, &event); err != nil {
			logger.Error("process event error", "event_id", event.ID, "error", err)
		} else {
			logger.Info("event processed", "event_id", event.ID, "user_id", event.UserID, "type", event.EventType)
		}

		if err := consumer.CommitMessages(rootCtx, msg); err != nil {
			logger.Error("commit message error", "error", err)
		}
	}

	logger.Info("consumer stopped")
}
