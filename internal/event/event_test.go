package event

import (
	"testing"
	"time"

	"github.com/google/uuid"
)

func TestNewSecurityEvent(t *testing.T) {
	e := NewSecurityEvent(
		AuthenticationFailure,
		Honeypot,
		"honeypot-01",
		"Failed SSH login attempt",
	)

	if _, err := uuid.Parse(e.ID); err != nil {
		t.Error("Expected a valid UUID")
	}

	if e.Timestamp.IsZero() {
		t.Error("Expected an initialised timestamp")
	}

	if e.Type != AuthenticationFailure {
		t.Error("Incorrect event type")
	}

	if e.Source != Honeypot {
		t.Error("Incorrect event source")
	}

	if e.Hostname != "honeypot-01" {
		t.Error("Incorrect hostname")
	}

	if e.Message != "Failed SSH login attempt" {
		t.Error("Incorrect message")
	}

	if e.Metadata == nil {
		t.Error("Metadata map was not initialised")
	}
}

func TestUniqueEventIDs(t *testing.T) {
	e1 := NewSecurityEvent(
		AuthenticationFailure,
		Honeypot,
		"host-01",
		"Failed login",
	)

	e2 := NewSecurityEvent(
		AuthenticationFailure,
		Honeypot,
		"host-01",
		"Failed login",
	)

	if e1.ID == e2.ID {
		t.Error("Two events generated identical IDs")
	}
}

func TestSecurityEventValidation(t *testing.T) {
	tests := []struct {
		name          string
		modify        func(*SecurityEvent)
		expectedError string
	}{
		{
			name:          "Valid event",
			modify:        func(e *SecurityEvent) {},
			expectedError: "",
		},
		{
			name: "Invalid ID",
			modify: func(e *SecurityEvent) {
				e.ID = "invalid"
			},
			expectedError: "invalid event ID",
		},
		{
			name: "Missing timestamp",
			modify: func(e *SecurityEvent) {
				e.Timestamp = time.Time{}
			},
			expectedError: "missing event timestamp",
		},
		{
			name: "Invalid event type",
			modify: func(e *SecurityEvent) {
				e.Type = EventType("unknown")
			},
			expectedError: "invalid event type",
		},
		{
			name: "Invalid event source",
			modify: func(e *SecurityEvent) {
				e.Source = EventSource("unknown")
			},
			expectedError: "invalid event source",
		},
		{
			name: "Missing hostname",
			modify: func(e *SecurityEvent) {
				e.Hostname = "   "
			},
			expectedError: "missing event hostname",
		},
		{
			name: "Missing message",
			modify: func(e *SecurityEvent) {
				e.Message = ""
			},
			expectedError: "missing event message",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			e := NewSecurityEvent(
				AuthenticationFailure,
				Honeypot,
				"host-01",
				"Failed login",
			)

			tt.modify(&e)

			err := e.Validate()

			if tt.expectedError == "" {
				if err != nil {
					t.Errorf("Unexpected error: %v", err)
				}
				return
			}

			if err == nil {
				t.Fatalf(
					"Expected error: %s",
					tt.expectedError,
				)
			}

			if err.Error() != tt.expectedError {
				t.Errorf(
					"Expected %q, got %q",
					tt.expectedError,
					err.Error(),
				)
			}
		})
	}
}
