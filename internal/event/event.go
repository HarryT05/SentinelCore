package event

import (
	"errors"
	"github.com/google/uuid"
	"net/netip"
	"strings"
	"time"
)

type EventType string

const (
	AuthenticationFailure EventType = "authentication_failure"
	AuthenticationSuccess EventType = "authentication_success"
	NetworkConnection     EventType = "network_connection"
	FileModification      EventType = "file_modification"
	ProcessCreation       EventType = "process_creation"
	PriviledgedChange     EventType = "priviledge_change"
)

type EventSource string

const (
	Honeypot EventSource = "honeypot"
	Network  EventSource = "network"
	Endpoint EventSource = "endpoint"
)

type SecurityEvent struct {
	ID            string         `json:"id"`
	Timestamp     time.Time      `json:"timestamp"`
	Type          EventType      `json:"type"`
	Source        EventSource    `json:"source"`
	Hostname      string         `json:"hostname"`
	SourceIP      netip.Addr     `json:"source_ip"`
	DestinationIP netip.Addr     `json:"destination_ip"`
	Message       string         `json:"message"`
	Metadata      map[string]any `json:"metadata"`
}

func NewSecurityEvent(eventType EventType, source EventSource, hostname string, message string) SecurityEvent {
	return SecurityEvent{
		ID:        uuid.NewString(),
		Timestamp: time.Now().UTC(),
		Type:      eventType,
		Source:    source,
		Hostname:  hostname,
		Message:   message,
		Metadata:  make(map[string]any),
	}
}

func (t EventType) IsValid() bool {
	switch t {
	case AuthenticationFailure,
		AuthenticationSuccess,
		NetworkConnection,
		FileModification,
		ProcessCreation,
		PriviledgedChange:
		return true
	default:
		return false
	}
}

func (s EventSource) IsValid() bool {
	switch s {
	case Honeypot, Network, Endpoint:
		return true
	default:
		return false
	}
}

func (e SecurityEvent) Validate() error {
	if _, err := uuid.Parse(e.ID); err != nil {
		return errors.New("invalid event ID")
	}

	if e.Timestamp.IsZero() {
		return errors.New("missing event timestamp")
	}

	if !e.Type.IsValid() {
		return errors.New("invalid event type")
	}

	if !e.Source.IsValid() {
		return errors.New("invalid event source")
	}

	if strings.TrimSpace(e.Hostname) == "" {
		return errors.New("missing event hostname")
	}

	if strings.TrimSpace(e.Message) == "" {
		return errors.New("missing event message")
	}

	return nil
}
