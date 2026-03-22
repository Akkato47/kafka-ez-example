package event_services

import (
	"context"
	"fmt"

	"github.com/Akkato47/go-kafka-example/internal/features/events/domain"
)

func processEvent(ctx context.Context, s *ProcessorService, event *domain.Event) error {
	if err := s.repo.SaveEvent(ctx, event); err != nil {
		return fmt.Errorf("save event: %w", err)
	}

	if err := s.repo.UpsertSummary(ctx, event.UserID, event.EventType, event.CreatedAt); err != nil {
		return fmt.Errorf("upsert summary: %w", err)
	}

	return nil
}
