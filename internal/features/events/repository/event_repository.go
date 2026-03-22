package event_repository

import (
	"context"
	"encoding/json"
	"fmt"

	"github.com/Akkato47/go-kafka-example/internal/features/events/domain"
	"github.com/jackc/pgx/v5/pgxpool"
)

type EventRepository struct {
	db *pgxpool.Pool
}

func NewEventRepository(db *pgxpool.Pool) *EventRepository {
	return &EventRepository{db: db}
}

func (r *EventRepository) SaveEvent(ctx context.Context, event *domain.Event) error {
	payload, err := json.Marshal(event.Payload)
	if err != nil {
		return fmt.Errorf("marshal payload: %w", err)
	}

	_, err = r.db.Exec(ctx,
		`INSERT INTO events (id, user_id, event_type, payload, created_at)
		 VALUES ($1, $2, $3, $4, $5)`,
		event.ID, event.UserID, string(event.EventType), payload, event.CreatedAt,
	)
	return err
}

func (r *EventRepository) UpsertSummary(ctx context.Context, userID string, eventType domain.EventType, occurredAt interface{}) error {
	_, err := r.db.Exec(ctx,
		`INSERT INTO event_summaries (user_id, event_type, count, last_event_at)
		 VALUES ($1, $2, 1, $3)
		 ON CONFLICT (user_id, event_type)
		 DO UPDATE SET
		   count = event_summaries.count + 1,
		   last_event_at = GREATEST(event_summaries.last_event_at, $3)`,
		userID, string(eventType), occurredAt,
	)
	return err
}

func (r *EventRepository) GetSummaries(ctx context.Context, userID string) ([]*domain.EventSummary, error) {
	rows, err := r.db.Query(ctx,
		`SELECT user_id, event_type, count, last_event_at
		 FROM event_summaries
		 WHERE user_id = $1
		 ORDER BY event_type`,
		userID,
	)
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	var summaries []*domain.EventSummary
	for rows.Next() {
		s := &domain.EventSummary{}
		var eventType string
		if err := rows.Scan(&s.UserID, &eventType, &s.Count, &s.LastEventAt); err != nil {
			return nil, err
		}
		s.EventType = domain.EventType(eventType)
		summaries = append(summaries, s)
	}

	return summaries, rows.Err()
}
