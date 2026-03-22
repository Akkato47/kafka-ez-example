package event_handlers

import (
	"context"

	"github.com/Akkato47/go-kafka-example/internal/core/transport/http/server"
	"github.com/Akkato47/go-kafka-example/internal/features/events/domain"
	event_services "github.com/Akkato47/go-kafka-example/internal/features/events/services"
)

type EventService interface {
	Publish(ctx context.Context, req event_services.PublishRequest) (*domain.Event, error)
	GetSummaries(ctx context.Context, userID string) ([]*domain.EventSummary, error)
}

type EventHandler struct {
	svc EventService
}

func NewEventHandler(svc EventService) *EventHandler {
	return &EventHandler{svc: svc}
}

func (h *EventHandler) Routes() []server.Route {
	return []server.Route{
		{Method: "POST", Path: "/events", Handler: h.publishEvent},
		{Method: "GET", Path: "/users/:user_id/summaries", Handler: h.getSummaries},
	}
}
