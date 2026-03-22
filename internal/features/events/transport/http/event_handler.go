package event_handlers

import (
	"net/http"

	"github.com/Akkato47/go-kafka-example/internal/core/transport/http/response"
	"github.com/Akkato47/go-kafka-example/internal/features/events/domain"
	event_services "github.com/Akkato47/go-kafka-example/internal/features/events/services"
	"github.com/gin-gonic/gin"
)

// publishEvent godoc
// @Summary      Publish user event
// @Description  Accepts a user event and publishes it to Kafka for async processing
// @Tags         events
// @Accept       json
// @Produce      json
// @Param        request  body      event_services.PublishRequest          true  "Event payload"
// @Success      202      {object}  response.Response{data=domain.Event}   "Event accepted"
// @Failure      400      {object}  response.Response                       "Invalid request body"
// @Failure      422      {object}  response.Response                       "Invalid event type or publish error"
// @Router       /events [post]
func (h *EventHandler) publishEvent(c *gin.Context) {
	var req event_services.PublishRequest
	if err := c.ShouldBindJSON(&req); err != nil {
		response.SendFailResponse(c, http.StatusBadRequest, err.Error())
		return
	}

	event, err := h.svc.Publish(c.Request.Context(), req)
	if err != nil {
		response.SendFailResponse(c, http.StatusUnprocessableEntity, err.Error())
		return
	}

	response.SendSuccessResponse(c, http.StatusAccepted, event)
}

// getSummaries godoc
// @Summary      Get user event summaries
// @Description  Returns aggregated event counts per event type for a given user
// @Tags         events
// @Produce      json
// @Param        user_id  path      string                                              true  "User ID"
// @Success      200      {object}  response.Response{data=[]domain.EventSummary}       "Aggregated summaries"
// @Failure      500      {object}  response.Response                                   "Internal server error"
// @Router       /users/{user_id}/summaries [get]
func (h *EventHandler) getSummaries(c *gin.Context) {
	userID := c.Param("user_id")
	if userID == "" {
		response.SendFailResponse(c, http.StatusBadRequest, "user_id is required")
		return
	}

	summaries, err := h.svc.GetSummaries(c.Request.Context(), userID)
	if err != nil {
		response.SendFailResponse(c, http.StatusInternalServerError, "failed to fetch summaries")
		return
	}

	if summaries == nil {
		summaries = make([]*domain.EventSummary, 0)
	}

	response.SendSuccessResponse(c, http.StatusOK, summaries)
}
