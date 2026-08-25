package codec

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"time"

	"relaycore/internal/model"
)

const Version = 1

type Snapshot struct {
	Version    int              `json:"version"`
	CreatedAt  time.Time        `json:"created_at"`
	Messages   []model.Message  `json:"messages"`
	Deliveries []model.Delivery `json:"deliveries"`
	Endpoints  []model.Endpoint `json:"endpoints"`
}

func Encode(snapshot Snapshot) ([]byte, error) {
	if snapshot.Version == 0 {
		snapshot.Version = Version
	}
	if snapshot.Version != Version {
		return nil, fmt.Errorf("codec: unsupported version %d", snapshot.Version)
	}
	if snapshot.CreatedAt.IsZero() {
		return nil, errors.New("codec: snapshot time is required")
	}
	return json.Marshal(snapshot)
}

func EncodeIndent(snapshot Snapshot) ([]byte, error) {
	payload, err := Encode(snapshot)
	if err != nil {
		return nil, err
	}
	var out bytes.Buffer
	if err := json.Indent(&out, payload, "", "  "); err != nil {
		return nil, err
	}
	out.WriteByte('\n')
	return out.Bytes(), nil
}

func Decode(payload []byte) (Snapshot, error) {
	decoder := json.NewDecoder(bytes.NewReader(payload))
	decoder.DisallowUnknownFields()
	var snapshot Snapshot
	if err := decoder.Decode(&snapshot); err != nil {
		return Snapshot{}, fmt.Errorf("codec: decode snapshot: %w", err)
	}
	if snapshot.Version != Version {
		return Snapshot{}, fmt.Errorf("codec: unsupported version %d", snapshot.Version)
	}
	if snapshot.CreatedAt.IsZero() {
		return Snapshot{}, errors.New("codec: snapshot time is missing")
	}
	for i := range snapshot.Messages {
		snapshot.Messages[i] = snapshot.Messages[i].Clone()
	}
	for i := range snapshot.Deliveries {
		snapshot.Deliveries[i] = snapshot.Deliveries[i].Clone()
	}
	for i := range snapshot.Endpoints {
		snapshot.Endpoints[i] = snapshot.Endpoints[i].Clone()
	}
	return snapshot, nil
}

func Merge(base, incoming Snapshot) Snapshot {
	messages := make(map[string]model.Message)
	deliveries := make(map[string]model.Delivery)
	endpoints := make(map[string]model.Endpoint)
	for _, snapshot := range []Snapshot{base, incoming} {
		for _, item := range snapshot.Messages {
			messages[item.ID] = item.Clone()
		}
		for _, item := range snapshot.Deliveries {
			current, exists := deliveries[item.ID]
			if !exists || current.UpdatedAt.Before(item.UpdatedAt) {
				deliveries[item.ID] = item.Clone()
			}
		}
		for _, item := range snapshot.Endpoints {
			endpoints[item.ID] = item.Clone()
		}
	}
	out := Snapshot{Version: Version, CreatedAt: incoming.CreatedAt}
	if out.CreatedAt.Before(base.CreatedAt) {
		out.CreatedAt = base.CreatedAt
	}
	for _, item := range messages {
		out.Messages = append(out.Messages, item)
	}
	for _, item := range deliveries {
		out.Deliveries = append(out.Deliveries, item)
	}
	for _, item := range endpoints {
		out.Endpoints = append(out.Endpoints, item)
	}
	return out
}
