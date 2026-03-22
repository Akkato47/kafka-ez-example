package handlers_test

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/Akkato47/go-kafka-example/internal/features/events/domain"
	event_services "github.com/Akkato47/go-kafka-example/internal/features/events/services"
	event_handlers "github.com/Akkato47/go-kafka-example/internal/features/events/transport/http"
	"github.com/gin-gonic/gin"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

type mockEventService struct {
	publishFn      func(ctx context.Context, req event_services.PublishRequest) (*domain.Event, error)
	getSummariesFn func(ctx context.Context, userID string) ([]*domain.EventSummary, error)
}

func (m *mockEventService) Publish(ctx context.Context, req event_services.PublishRequest) (*domain.Event, error) {
	return m.publishFn(ctx, req)
}

func (m *mockEventService) GetSummaries(ctx context.Context, userID string) ([]*domain.EventSummary, error) {
	return m.getSummariesFn(ctx, userID)
}

func setupRouter(svc event_handlers.EventService) *gin.Engine {
	gin.SetMode(gin.TestMode)
	r := gin.New()
	h := event_handlers.NewEventHandler(svc)
	for _, route := range h.Routes() {
		r.Handle(route.Method, route.Path, route.Handler)
	}
	return r
}

func toJSON(t *testing.T, v any) *bytes.Buffer {
	t.Helper()
	b, err := json.Marshal(v)
	require.NoError(t, err)
	return bytes.NewBuffer(b)
}

func parseResponse(t *testing.T, body *bytes.Buffer) map[string]any {
	t.Helper()
	var resp map[string]any
	require.NoError(t, json.Unmarshal(body.Bytes(), &resp))
	return resp
}

func TestPublishEvent_InvalidJSON(t *testing.T) {
	r := setupRouter(&mockEventService{})
	req := httptest.NewRequest(http.MethodPost, "/events", bytes.NewBufferString("bad-json"))
	req.Header.Set("Content-Type", "application/json")
	w := httptest.NewRecorder()
	r.ServeHTTP(w, req)

	assert.Equal(t, http.StatusBadRequest, w.Code)
	resp := parseResponse(t, w.Body)
	assert.Equal(t, false, resp["success"])
}

func TestPublishEvent_ServiceError(t *testing.T) {
	svc := &mockEventService{
		publishFn: func(_ context.Context, _ event_services.PublishRequest) (*domain.Event, error) {
			return nil, errors.New("kafka unavailable")
		},
	}
	r := setupRouter(svc)

	body := toJSON(t, map[string]string{"user_id": "u1", "event_type": "click"})
	req := httptest.NewRequest(http.MethodPost, "/events", body)
	req.Header.Set("Content-Type", "application/json")
	w := httptest.NewRecorder()
	r.ServeHTTP(w, req)

	assert.Equal(t, http.StatusUnprocessableEntity, w.Code)
	resp := parseResponse(t, w.Body)
	assert.Equal(t, false, resp["success"])
}

func TestPublishEvent_Success(t *testing.T) {
	now := time.Now()
	svc := &mockEventService{
		publishFn: func(_ context.Context, req event_services.PublishRequest) (*domain.Event, error) {
			return &domain.Event{
				ID:        "evt-123",
				UserID:    req.UserID,
				EventType: req.EventType,
				CreatedAt: now,
			}, nil
		},
	}
	r := setupRouter(svc)

	body := toJSON(t, map[string]string{"user_id": "u1", "event_type": "click"})
	req := httptest.NewRequest(http.MethodPost, "/events", body)
	req.Header.Set("Content-Type", "application/json")
	w := httptest.NewRecorder()
	r.ServeHTTP(w, req)

	assert.Equal(t, http.StatusAccepted, w.Code)
	resp := parseResponse(t, w.Body)
	assert.Equal(t, true, resp["success"])
	data := resp["data"].(map[string]any)
	assert.Equal(t, "evt-123", data["id"])
}

func TestGetSummaries_ServiceError(t *testing.T) {
	svc := &mockEventService{
		getSummariesFn: func(_ context.Context, _ string) ([]*domain.EventSummary, error) {
			return nil, errors.New("db error")
		},
	}
	r := setupRouter(svc)

	req := httptest.NewRequest(http.MethodGet, "/users/user-1/summaries", nil)
	w := httptest.NewRecorder()
	r.ServeHTTP(w, req)

	assert.Equal(t, http.StatusInternalServerError, w.Code)
}

func TestGetSummaries_Success(t *testing.T) {
	now := time.Now()
	svc := &mockEventService{
		getSummariesFn: func(_ context.Context, userID string) ([]*domain.EventSummary, error) {
			return []*domain.EventSummary{
				{UserID: userID, EventType: domain.EventTypeClick, Count: 3, LastEventAt: now},
			}, nil
		},
	}
	r := setupRouter(svc)

	req := httptest.NewRequest(http.MethodGet, "/users/user-1/summaries", nil)
	w := httptest.NewRecorder()
	r.ServeHTTP(w, req)

	assert.Equal(t, http.StatusOK, w.Code)
	resp := parseResponse(t, w.Body)
	assert.Equal(t, true, resp["success"])
}
