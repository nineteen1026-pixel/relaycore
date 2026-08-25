package validate

import (
	"errors"
	"fmt"
	"net/url"
	"regexp"
	"strings"
	"time"

	"relaycore/internal/model"
)

var tokenPattern = regexp.MustCompile(`^[a-zA-Z0-9][a-zA-Z0-9._-]{0,127}$`)
var topicPattern = regexp.MustCompile(`^[a-zA-Z0-9*?][a-zA-Z0-9._*?-]{0,127}$`)

type Issues []error

func (i Issues) Error() string {
	parts := make([]string, 0, len(i))
	for _, issue := range i {
		parts = append(parts, issue.Error())
	}
	return strings.Join(parts, "; ")
}

func (i Issues) Unwrap() []error { return []error(i) }

func Message(m model.Message, now time.Time) error {
	var issues Issues
	if !tokenPattern.MatchString(m.ID) {
		issues = append(issues, errors.New("message id must be a token"))
	}
	if !tokenPattern.MatchString(m.Topic) {
		issues = append(issues, errors.New("topic must be a token"))
	}
	if !m.Priority.Valid() {
		issues = append(issues, errors.New("priority is outside the supported range"))
	}
	if len(m.Payload) == 0 {
		issues = append(issues, errors.New("payload is empty"))
	}
	if len(m.Payload) > 1<<20 {
		issues = append(issues, errors.New("payload exceeds 1 MiB"))
	}
	if m.CreatedAt.IsZero() || m.CreatedAt.After(now.Add(time.Minute)) {
		issues = append(issues, errors.New("created_at is missing or in the future"))
	}
	for name := range m.Headers {
		if strings.TrimSpace(name) == "" || strings.ContainsAny(name, "\r\n") {
			issues = append(issues, fmt.Errorf("invalid header name %q", name))
		}
	}
	if len(issues) > 0 {
		return issues
	}
	return nil
}

func Endpoint(e model.Endpoint) error {
	var issues Issues
	if !tokenPattern.MatchString(e.ID) {
		issues = append(issues, errors.New("endpoint id must be a token"))
	}
	if strings.TrimSpace(e.Name) == "" {
		issues = append(issues, errors.New("endpoint name is required"))
	}
	u, err := url.Parse(e.URL)
	if err != nil || u.Host == "" || (u.Scheme != "http" && u.Scheme != "https") {
		issues = append(issues, errors.New("endpoint URL must use http or https"))
	}
	if len(e.Topics) == 0 {
		issues = append(issues, errors.New("at least one topic is required"))
	}
	for _, topic := range e.Topics {
		if !topicPattern.MatchString(topic) {
			issues = append(issues, fmt.Errorf("invalid topic %q", topic))
		}
	}
	if e.Timeout < 100*time.Millisecond || e.Timeout > 2*time.Minute {
		issues = append(issues, errors.New("timeout must be between 100ms and 2m"))
	}
	if e.MaxAttempts < 1 || e.MaxAttempts > 20 {
		issues = append(issues, errors.New("max_attempts must be between 1 and 20"))
	}
	if e.MaxConcurrent < 1 || e.MaxConcurrent > 1000 {
		issues = append(issues, errors.New("max_concurrent must be between 1 and 1000"))
	}
	if len(issues) > 0 {
		return issues
	}
	return nil
}
