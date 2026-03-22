package domain

import (
	"encoding/json"
	"time"
)

type EventType string

const (
	EventTypePageView EventType = "page_view"
	EventTypeClick    EventType = "click"
	EventTypePurchase EventType = "purchase"
	EventTypeSignup   EventType = "signup"
	EventTypeLogin    EventType = "login"
)

func (e EventType) IsValid() bool {
	switch e {
	case EventTypePageView, EventTypeClick, EventTypePurchase, EventTypeSignup, EventTypeLogin:
		return true
	}
	return false
}

type Event struct {
	ID        string          `json:"id"`
	UserID    string          `json:"user_id"`
	EventType EventType       `json:"event_type"`
	Payload   json.RawMessage `json:"payload,omitempty" swaggertype:"object"`
	CreatedAt time.Time       `json:"created_at"`
}

type EventSummary struct {
	UserID      string    `json:"user_id"`
	EventType   EventType `json:"event_type"`
	Count       int64     `json:"count"`
	LastEventAt time.Time `json:"last_event_at"`
}
