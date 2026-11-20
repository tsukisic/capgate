package protocol

import (
	"encoding/json"
	"net/http"
)

// WriteError writes the JSON error shared by the /v1 endpoints.
func WriteError(w http.ResponseWriter, status int, code, message string) {
	type detail struct {
		Message string `json:"message"`
		Type    string `json:"type"`
		Code    string `json:"code"`
	}
	response := struct {
		Error detail `json:"error"`
	}{Error: detail{Message: message, Type: "gateway_error", Code: code}}
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(response)
}
