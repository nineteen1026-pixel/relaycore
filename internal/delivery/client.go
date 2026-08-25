package delivery

import (
	"bytes"
	"context"
	"fmt"
	"io"
	"net/http"
	"strconv"
	"time"

	"relaycore/internal/model"
	"relaycore/internal/signing"
)

type Result struct {
	StatusCode int
	Headers    http.Header
	Body       []byte
}

func (r Result) Successful() bool { return r.StatusCode >= 200 && r.StatusCode < 300 }

type Client interface {
	Deliver(context.Context, model.Endpoint, model.Message, int) (Result, error)
}

type HTTPClient struct {
	Client      *http.Client
	MaxResponse int64
	UserAgent   string
}

func NewHTTP(client *http.Client) *HTTPClient {
	if client == nil {
		client = &http.Client{}
	}
	return &HTTPClient{Client: client, MaxResponse: 64 << 10, UserAgent: "relaycore/1.0"}
}

func (c *HTTPClient) Deliver(ctx context.Context, endpoint model.Endpoint, message model.Message, attempt int) (Result, error) {
	timeout := endpoint.Timeout
	if timeout <= 0 {
		timeout = 10 * time.Second
	}
	ctx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, endpoint.URL, bytes.NewReader(message.Payload))
	if err != nil {
		return Result{}, fmt.Errorf("delivery: create request: %w", err)
	}
	for name, value := range message.Headers {
		req.Header.Set(name, value)
	}
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("User-Agent", c.UserAgent)
	req.Header.Set("X-Relaycore-Message", message.ID)
	req.Header.Set("X-Relaycore-Attempt", strconv.Itoa(attempt))
	if endpoint.Secret != "" {
		req.Header.Set(signing.Header, signing.Sign(endpoint.Secret, time.Now().UTC(), message.Payload))
	}
	response, err := c.Client.Do(req)
	if err != nil {
		return Result{}, fmt.Errorf("delivery: request: %w", err)
	}
	defer response.Body.Close()
	limit := c.MaxResponse
	if limit < 1 {
		limit = 64 << 10
	}
	body, readErr := io.ReadAll(io.LimitReader(response.Body, limit+1))
	if readErr != nil {
		return Result{}, fmt.Errorf("delivery: read response: %w", readErr)
	}
	if int64(len(body)) > limit {
		body = body[:limit]
	}
	return Result{StatusCode: response.StatusCode, Headers: response.Header.Clone(), Body: body}, nil
}

// Simulator is useful for local demonstrations and deterministic tests.
type Simulator struct {
	FailuresBeforeSuccess map[string]int
	StatusCode            int
	Delay                 time.Duration
}

func (s *Simulator) Deliver(ctx context.Context, endpoint model.Endpoint, message model.Message, attempt int) (Result, error) {
	if s.Delay > 0 {
		timer := time.NewTimer(s.Delay)
		defer timer.Stop()
		select {
		case <-ctx.Done():
			return Result{}, ctx.Err()
		case <-timer.C:
		}
	}
	if attempt <= s.FailuresBeforeSuccess[endpoint.ID] {
		return Result{StatusCode: http.StatusServiceUnavailable}, nil
	}
	status := s.StatusCode
	if status == 0 {
		status = http.StatusNoContent
	}
	return Result{StatusCode: status, Headers: make(http.Header)}, nil
}
