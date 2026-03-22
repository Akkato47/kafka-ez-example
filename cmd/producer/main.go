// @title          Go Kafka Example API
// @version        1.0
// @description    Event-driven user event tracking service. Publishes events to Kafka, aggregates results in PostgreSQL.
// @host           localhost:8000
// @BasePath       /
package main

import (
	"context"
	"log"
	"log/slog"
	"os"
	"os/signal"
	"syscall"
	"time"

	_ "github.com/Akkato47/go-kafka-example/docs"
	"github.com/Akkato47/go-kafka-example/internal/core/config"
	"github.com/Akkato47/go-kafka-example/internal/core/database"
	kafka "github.com/Akkato47/go-kafka-example/internal/core/kafka"
	"github.com/Akkato47/go-kafka-example/internal/core/transport/http/server"
	event_repository "github.com/Akkato47/go-kafka-example/internal/features/events/repository"
	event_services "github.com/Akkato47/go-kafka-example/internal/features/events/services"
	event_handlers "github.com/Akkato47/go-kafka-example/internal/features/events/transport/http"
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

	producer := kafka.NewProducer(cfg.KafkaBrokers, cfg.KafkaTopic)
	defer producer.Close()

	repo := event_repository.NewEventRepository(pool)
	svc := event_services.NewEventService(repo, producer)
	handler := event_handlers.NewEventHandler(svc)

	srv := server.New(
		server.Config{
			Port:            cfg.AppPort,
			ShutdownTimeout: 15 * time.Second,
			DrainDelay:      5 * time.Second,
			HardStopDelay:   3 * time.Second,
		},
		logger,
	)

	eventsGroup := server.NewRouterGroup("")
	eventsGroup.AddRoutes(handler.Routes()...)
	srv.RegisterGroups(eventsGroup)
	srv.RegisterSwagger()

	if err := srv.Run(rootCtx); err != nil {
		logger.Error("server error", slog.String("error", err.Error()))
	}
}
