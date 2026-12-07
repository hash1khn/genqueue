package api

import (
	"encoding/json"
	"net/http"
	"slices"
	"testing"

	"github.com/google/uuid"

	"github.com/hash1khn/genqueue/internal/events"
	"github.com/hash1khn/genqueue/internal/store"
)

func TestCancel(t *testing.T) {
	router, fs := testServer(t)

	// newJob creates a job through the API and moves it to status.
	newJob := func(t *testing.T, status string) string {
		t.Helper()
		rec := do(router, http.MethodPost, "/v1/generations", "pro-key", uuid.NewString(), validBody)
		var created createResponse
		if err := json.NewDecoder(rec.Body).Decode(&created); err != nil {
			t.Fatal(err)
		}
		fs.setStatus(created.ID, status)
		return created.ID
	}

	tests := []struct {
		name        string
		status      string // the job's status before the DELETE
		apiKey      string
		wantCode    int
		wantStatus  string // the job's status in the response body
		wantErr     string
		wantPublish bool
	}{
		{"queued is cancelled now", store.StatusQueued, "pro-key", http.StatusOK, store.StatusCancelled, "", false},
		{"retry_scheduled is cancelled now", store.StatusRetryScheduled, "pro-key", http.StatusOK, store.StatusCancelled, "", false},
		{"running is asked to stop", store.StatusRunning, "pro-key", http.StatusAccepted, store.StatusRunning, "", true},
		{"succeeded is a conflict", store.StatusSucceeded, "pro-key", http.StatusConflict, "", codeAlreadyTerminal, false},
		{"cancelled twice is a conflict", store.StatusCancelled, "pro-key", http.StatusConflict, "", codeAlreadyTerminal, false},
		{"another tenant's job is 404", store.StatusQueued, "free-key", http.StatusNotFound, "", codeNotFound, false},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			id := newJob(t, tt.status)
			rec := do(router, http.MethodDelete, "/v1/generations/"+id, tt.apiKey, "", "")
			if rec.Code != tt.wantCode {
				t.Fatalf("status = %d, want %d (body: %s)", rec.Code, tt.wantCode, rec.Body.String())
			}
			if tt.wantErr != "" {
				if code := errorCode(t, rec); code != tt.wantErr {
					t.Errorf("error code = %q, want %q", code, tt.wantErr)
				}
			} else {
				var got generationResponse
				if err := json.NewDecoder(rec.Body).Decode(&got); err != nil {
					t.Fatal(err)
				}
				if got.ID != id || got.Status != tt.wantStatus {
					t.Errorf("body = %+v, want id %s with status %s", got, id, tt.wantStatus)
				}
			}
			if published := slices.Contains(fs.published, id); published != tt.wantPublish {
				t.Errorf("gen:cancel published = %v, want %v", published, tt.wantPublish)
			}
			// Only a cancel that finished the job announces it; on a 202 the
			// worker publishes done when it actually stops.
			var wantEvents []events.Event
			if tt.wantCode == http.StatusOK {
				wantEvents = []events.Event{events.Done(store.StatusCancelled, "")}
			}
			if got := fs.eventsOf(id); !slices.Equal(got, wantEvents) {
				t.Errorf("events = %+v, want %+v", got, wantEvents)
			}
		})
	}

	t.Run("not a uuid is 404", func(t *testing.T) {
		if rec := do(router, http.MethodDelete, "/v1/generations/nope", "pro-key", "", ""); rec.Code != http.StatusNotFound {
			t.Errorf("status = %d, want 404", rec.Code)
		}
	})
}
