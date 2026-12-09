package transport

import (
	"errors"
	"fmt"
	"net/url"
	"os"
)

// RabbitConfigFromEnv returns the RabbitMQ configuration of the programs:
//
//	AMQP_URL         one broker URL, or the brokers of a cluster separated by
//	                 commas, e.g. amqp://u:p@localhost:5672/,amqp://u:p@localhost:5673/
//	AMQP_QUEUE_TYPE  "quorum" (default, replicated) or "classic"
//
// It also returns the URLs without passwords, for the log.
func RabbitConfigFromEnv() (RabbitConfig, []string, error) {
	list := os.Getenv("AMQP_URL")
	if list == "" {
		return RabbitConfig{}, nil, errors.New("AMQP_URL is not set")
	}
	urls := ParseURLs(list)
	redacted := make([]string, len(urls))
	for i, raw := range urls {
		u, err := url.Parse(raw)
		if err != nil {
			// Do not wrap err: its text contains the URL with the password.
			return RabbitConfig{}, nil, fmt.Errorf("AMQP_URL: URL %d is not valid", i+1)
		}
		redacted[i] = u.Redacted()
	}
	cfg := DefaultRabbitConfig(urls)
	switch qt := os.Getenv("AMQP_QUEUE_TYPE"); qt {
	case "":
	case "quorum", "classic":
		cfg.QueueType = qt
	default:
		return RabbitConfig{}, nil, fmt.Errorf("AMQP_QUEUE_TYPE %q: want quorum or classic", qt)
	}
	return cfg, redacted, nil
}
