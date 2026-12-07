package api

import (
	"log/slog"
	"net/http"
	"strconv"
)

// Error codes are part of the API contract: clients switch on them, so they
// never change once published. Messages are for humans and can change.
const (
	codeInvalidRequest       = "invalid_request"
	codeRequestTooLarge      = "request_too_large"
	codeUnauthorized         = "unauthorized"
	codeNotFound             = "not_found"
	codeIdempotencyKeyReused = "idempotency_key_reused"
	codeAlreadyTerminal      = "already_terminal"
	codeRateLimited          = "rate_limited"
	codeTenantConcurrency    = "tenant_concurrency"
	codeQueueFull            = "queue_full"
	codeUnavailable          = "unavailable"
	codeInternal             = "internal_error"
)

type errorBody struct {
	Error errorDetail `json:"error"`
}

type errorDetail struct {
	Code        string `json:"code"`
	Message     string `json:"message"`
	RetryAfterS int    `json:"retry_after_s,omitempty"` // omitted when 0; set on 429s
}

// writeError sends the standard error shape: {"error": {"code": ..., "message": ...}}.
func writeError(w http.ResponseWriter, status int, code, message string) {
	writeJSON(w, status, errorBody{Error: errorDetail{Code: code, Message: message}})
}

// writeRetryLater sends a 429 with the wait in both places clients look: the
// standard Retry-After header (whole seconds) and retry_after_s in the body.
func writeRetryLater(w http.ResponseWriter, code string, retryAfterS int, message string) {
	w.Header().Set("Retry-After", strconv.Itoa(retryAfterS))
	writeJSON(w, http.StatusTooManyRequests, errorBody{Error: errorDetail{
		Code: code, Message: message, RetryAfterS: retryAfterS,
	}})
}

// internalError logs the real cause and sends the client a generic 500. The
// request ID in both lets you find the log line for a user's bug report.
func internalError(w http.ResponseWriter, r *http.Request, log *slog.Logger, err error) {
	log.ErrorContext(r.Context(), "internal error",
		"err", err, "path", r.URL.Path, "request_id", requestIDFrom(r.Context()))
	writeError(w, http.StatusInternalServerError, codeInternal,
		"something went wrong; quote request id "+requestIDFrom(r.Context()))
}
