package api

import (
	"log/slog"
	"net/http"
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
	codeInternal             = "internal_error"
)

type errorBody struct {
	Error errorDetail `json:"error"`
}

type errorDetail struct {
	Code        string `json:"code"`
	Message     string `json:"message"`
	RetryAfterS int    `json:"retry_after_s,omitempty"` // omitted when 0; used by 429s in M3
}

// writeError sends the standard error shape: {"error": {"code": ..., "message": ...}}.
func writeError(w http.ResponseWriter, status int, code, message string) {
	writeJSON(w, status, errorBody{Error: errorDetail{Code: code, Message: message}})
}

// internalError logs the real cause and sends the client a generic 500. The
// request ID in both lets you find the log line for a user's bug report.
func internalError(w http.ResponseWriter, r *http.Request, log *slog.Logger, err error) {
	log.ErrorContext(r.Context(), "internal error",
		"err", err, "path", r.URL.Path, "request_id", requestIDFrom(r.Context()))
	writeError(w, http.StatusInternalServerError, codeInternal,
		"something went wrong; quote request id "+requestIDFrom(r.Context()))
}
