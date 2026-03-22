package event_services

import (
	"context"
	"encoding/json"
	"fmt"
	"time"

	"github.com/Akkato47/go-kafka-example/internal/features/events/domain"
	"github.com/google/uuid"
)

func publishEvent(ctx context.Context, s *EventService, req PublishRequest) (*domain.Event, error) {
	if !req.EventType.IsValid() {
		return nil, fmt.Errorf("invalid event_type: %s", req.EventType)
	}

	event := &domain.Event{
		ID:        uuid.New().String(),
		UserID:    req.UserID,
		EventType: req.EventType,
		CreatedAt: time.Now().UTC(),
	}

	if req.Payload != nil {
		raw, err := json.Marshal(req.Payload)
		if err != nil {
			return nil, fmt.Errorf("marshal payload: %w", err)
		}
		event.Payload = raw
	}

	data, err := json.Marshal(event)
	if err != nil {
		return nil, fmt.Errorf("marshal event: %w", err)
	}

	if err := s.producer.Publish(ctx, []byte(event.UserID), data); err != nil {
		return nil, fmt.Errorf("publish to kafka: %w", err)
	}

	return event, nil
}
