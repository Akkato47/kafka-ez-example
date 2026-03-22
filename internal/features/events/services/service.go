package event_services

import (
	"context"

	"github.com/Akkato47/go-kafka-example/internal/features/events/domain"
)

type EventRepository interface {
	SaveEvent(ctx context.Context, event *domain.Event) error
	UpsertSummary(ctx context.Context, userID string, eventType domain.EventType, occurredAt interface{}) error
	GetSummaries(ctx context.Context, userID string) ([]*domain.EventSummary, error)
}

type KafkaProducer interface {
	Publish(ctx context.Context, key, value []byte) error
}

type EventService struct {
	repo     EventRepository
	producer KafkaProducer
}

func NewEventService(repo EventRepository, producer KafkaProducer) *EventService {
	return &EventService{repo: repo, producer: producer}
}

type PublishRequest struct {
	UserID    string           `json:"user_id" binding:"required"`
	EventType domain.EventType `json:"event_type" binding:"required"`
	Payload   interface{}      `json:"payload,omitempty"`
}

func (s *EventService) Publish(ctx context.Context, req PublishRequest) (*domain.Event, error) {
	return publishEvent(ctx, s, req)
}

func (s *EventService) GetSummaries(ctx context.Context, userID string) ([]*domain.EventSummary, error) {
	return s.repo.GetSummaries(ctx, userID)
}

type ProcessorService struct {
	repo EventRepository
}

func NewProcessorService(repo EventRepository) *ProcessorService {
	return &ProcessorService{repo: repo}
}

func (s *ProcessorService) Process(ctx context.Context, event *domain.Event) error {
	return processEvent(ctx, s, event)
}
