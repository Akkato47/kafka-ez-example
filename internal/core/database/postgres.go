package database

import (
	"context"
	"fmt"
	"log/slog"

	"github.com/Akkato47/go-kafka-example/internal/core/config"
	"github.com/jackc/pgx/v5/pgxpool"
)

func Connect(ctx context.Context, cfg *config.Config) (*pgxpool.Pool, error) {
	dsn := fmt.Sprintf(
		"host=%s port=%s user=%s password=%s dbname=%s sslmode=%s",
		cfg.DbHost, cfg.DbPort, cfg.DbUser, cfg.DbPassword, cfg.DbName, cfg.DbSslMode,
	)
	pool, err := pgxpool.New(ctx, dsn)
	if err != nil {
		slog.Error("unable to create connection pool", "error", err)
		return nil, err
	}

	if err = pool.Ping(ctx); err != nil {
		slog.Error("unable to ping database", "error", err)
		pool.Close()
		return nil, err
	}

	slog.Info("connected to PostgreSQL")
	return pool, nil
}
