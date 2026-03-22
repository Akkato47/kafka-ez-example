package services_test

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/Akkato47/go-kafka-example/internal/features/events/domain"
	event_services "github.com/Akkato47/go-kafka-example/internal/features/events/services"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

type mockRepo struct {
	saveEventFn     func(ctx context.Context, event *domain.Event) error
	upsertSummaryFn func(ctx context.Context, userID string, eventType domain.EventType, occurredAt interface{}) error
	getSummariesFn  func(ctx context.Context, userID string) ([]*domain.EventSummary, error)
}

func (m *mockRepo) SaveEvent(ctx context.Context, event *domain.Event) error {
	return m.saveEventFn(ctx, event)
}

func (m *mockRepo) UpsertSummary(ctx context.Context, userID string, eventType domain.EventType, occurredAt interface{}) error {
	return m.upsertSummaryFn(ctx, userID, eventType, occurredAt)
}

func (m *mockRepo) GetSummaries(ctx context.Context, userID string) ([]*domain.EventSummary, error) {
	return m.getSummariesFn(ctx, userID)
}

type mockProducer struct {
	publishFn func(ctx context.Context, key, value []byte) error
}

func (m *mockProducer) Publish(ctx context.Context, key, value []byte) error {
	return m.publishFn(ctx, key, value)
}

func TestPublish_InvalidEventType(t *testing.T) {
	svc := event_services.NewEventService(&mockRepo{}, &mockProducer{})

	_, err := svc.Publish(context.Background(), event_services.PublishRequest{
		UserID:    "user-1",
		EventType: "invalid_type",
	})

	require.Error(t, err)
	assert.Contains(t, err.Error(), "invalid event_type")
}

func TestPublish_KafkaError(t *testing.T) {
	producer := &mockProducer{
		publishFn: func(_ context.Context, _, _ []byte) error {
			return errors.New("kafka unavailable")
		},
	}
	svc := event_services.NewEventService(&mockRepo{}, producer)

	_, err := svc.Publish(context.Background(), event_services.PublishRequest{
		UserID:    "user-1",
		EventType: domain.EventTypeClick,
	})

	require.Error(t, err)
	assert.Contains(t, err.Error(), "publish to kafka")
}

func TestPublish_Success(t *testing.T) {
	producer := &mockProducer{
		publishFn: func(_ context.Context, _, _ []byte) error {
			return nil
		},
	}
	svc := event_services.NewEventService(&mockRepo{}, producer)

	event, err := svc.Publish(context.Background(), event_services.PublishRequest{
		UserID:    "user-1",
		EventType: domain.EventTypePageView,
	})

	require.NoError(t, err)
	assert.Equal(t, "user-1", event.UserID)
	assert.Equal(t, domain.EventTypePageView, event.EventType)
	assert.NotEmpty(t, event.ID)
}

func TestProcess_SaveEventError(t *testing.T) {
	repo := &mockRepo{
		saveEventFn: func(_ context.Context, _ *domain.Event) error {
			return errors.New("db error")
		},
	}
	processor := event_services.NewProcessorService(repo)

	err := processor.Process(context.Background(), &domain.Event{
		ID:        "evt-1",
		UserID:    "user-1",
		EventType: domain.EventTypeLogin,
		CreatedAt: time.Now(),
	})

	require.Error(t, err)
	assert.Contains(t, err.Error(), "save event")
}

func TestProcess_UpsertSummaryError(t *testing.T) {
	repo := &mockRepo{
		saveEventFn: func(_ context.Context, _ *domain.Event) error {
			return nil
		},
		upsertSummaryFn: func(_ context.Context, _ string, _ domain.EventType, _ interface{}) error {
			return errors.New("db error")
		},
	}
	processor := event_services.NewProcessorService(repo)

	err := processor.Process(context.Background(), &domain.Event{
		ID:        "evt-1",
		UserID:    "user-1",
		EventType: domain.EventTypeLogin,
		CreatedAt: time.Now(),
	})

	require.Error(t, err)
	assert.Contains(t, err.Error(), "upsert summary")
}

func TestProcess_Success(t *testing.T) {
	repo := &mockRepo{
		saveEventFn: func(_ context.Context, _ *domain.Event) error {
			return nil
		},
		upsertSummaryFn: func(_ context.Context, _ string, _ domain.EventType, _ interface{}) error {
			return nil
		},
	}
	processor := event_services.NewProcessorService(repo)

	err := processor.Process(context.Background(), &domain.Event{
		ID:        "evt-1",
		UserID:    "user-1",
		EventType: domain.EventTypePurchase,
		CreatedAt: time.Now(),
	})

	require.NoError(t, err)
}

func TestGetSummaries_Success(t *testing.T) {
	now := time.Now()
	repo := &mockRepo{
		getSummariesFn: func(_ context.Context, userID string) ([]*domain.EventSummary, error) {
			return []*domain.EventSummary{
				{UserID: userID, EventType: domain.EventTypeClick, Count: 5, LastEventAt: now},
			}, nil
		},
	}
	svc := event_services.NewEventService(repo, &mockProducer{})

	summaries, err := svc.GetSummaries(context.Background(), "user-1")

	require.NoError(t, err)
	require.Len(t, summaries, 1)
	assert.Equal(t, int64(5), summaries[0].Count)
}
