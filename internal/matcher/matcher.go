package matcher

import (
	"path"
	"sort"
	"strings"

	"relaycore/internal/model"
)

// Match reports whether a message belongs to an endpoint subscription.
// Topics use shell-style wildcards, while header requirements are exact.
func Match(endpoint model.Endpoint, message model.Message) bool {
	if !endpoint.Enabled {
		return false
	}
	topicMatch := false
	for _, pattern := range endpoint.Topics {
		ok, err := path.Match(pattern, message.Topic)
		if err == nil && ok {
			topicMatch = true
			break
		}
	}
	if !topicMatch {
		return false
	}
	for name, expected := range endpoint.HeaderMatch {
		actual, ok := header(message.Headers, name)
		if !ok || actual != expected {
			return false
		}
	}
	return true
}

func Select(endpoints []model.Endpoint, message model.Message) []model.Endpoint {
	out := make([]model.Endpoint, 0)
	for _, endpoint := range endpoints {
		if Match(endpoint, message) {
			out = append(out, endpoint.Clone())
		}
	}
	sort.SliceStable(out, func(i, j int) bool { return out[i].ID < out[j].ID })
	return out
}

func Explain(endpoint model.Endpoint, message model.Message) []string {
	var reasons []string
	if !endpoint.Enabled {
		reasons = append(reasons, "endpoint is disabled")
	}
	matched := false
	for _, pattern := range endpoint.Topics {
		if ok, _ := path.Match(pattern, message.Topic); ok {
			matched = true
			break
		}
	}
	if !matched {
		reasons = append(reasons, "topic does not match")
	}
	for name, expected := range endpoint.HeaderMatch {
		actual, ok := header(message.Headers, name)
		if !ok {
			reasons = append(reasons, "required header "+name+" is missing")
		} else if actual != expected {
			reasons = append(reasons, "required header "+name+" has a different value")
		}
	}
	return reasons
}

func header(headers map[string]string, name string) (string, bool) {
	for current, value := range headers {
		if strings.EqualFold(current, name) {
			return value, true
		}
	}
	return "", false
}
