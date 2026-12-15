// Package gateway implements the Tachyon HTTP server, middleware pipeline,
// and OpenAI-compatible API error responses.
package gateway

import (
	"encoding/json"
	"net/http"
)

// OpenAI-compatible error type constants.
const (
	ErrTypeInvalidRequest = "invalid_request_error"
	ErrTypeAuthentication = "authentication_error"
	ErrTypeRateLimit      = "rate_limit_error"
	ErrTypeServer         = "server_error"
	ErrTypeUpstream       = "upstream_error"
)

type apiErrorEnvelope struct {
	Error apiErrorBody `json:"error"`
}

type apiErrorBody struct {
	Message string `json:"message"`
	Type    string `json:"type"`
	Code    string `json:"code,omitempty"`
}

// WriteError writes an OpenAI-formatted JSON error response with the given
// HTTP status code.
func WriteError(w http.ResponseWriter, status int, errType, code, message string) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(apiErrorEnvelope{
		Error: apiErrorBody{
			Message: message,
			Type:    errType,
			Code:    code,
		},
	})
}
