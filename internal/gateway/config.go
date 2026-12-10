package gateway

import (
	"bytes"
	"encoding/json"
	"fmt"
	"io"
	"net"
	"net/url"
	"os"
	"regexp"
	"strconv"
	"strings"
	"time"
)

const (
	TotalTimeout = 10 * time.Second
	Cooldown     = 10 * time.Second
	DefaultTry   = 4 * time.Second
)

type Config struct {
	RateLimit        rateLimitConfig `json:"rate_limit,omitempty"`
	TotalTimeoutMS   int             `json:"total_timeout_ms,omitempty"`
	ForwardChat      bool            `json:"forward_chat,omitempty"`
	AttemptTimeoutMS int             `json:"attempt_timeout_ms"`
	Models           []ModelConfig   `json:"models"`
}

type ModelConfig struct {
	ID      string         `json:"id"`
	Servers []ServerConfig `json:"servers"`
}

type ServerConfig struct {
	ID              string `json:"id"`
	LoadURL         string `json:"load_url,omitempty"`
	BaseURL         string `json:"base_url"`
	UpstreamModel   string `json:"upstream_model"`
	ReasoningEffort string `json:"reasoning_effort,omitempty"`
	APIKeyEnv       string `json:"api_key_env"`
	key             string
}

var (
	identifier = regexp.MustCompile(`^[A-Za-z0-9][A-Za-z0-9._:/-]{0,127}$`)
	envName    = regexp.MustCompile(`^[A-Za-z_][A-Za-z0-9_]*$`)
)

func LoadConfig(path string) (Config, error) {
	raw, err := os.ReadFile(path)
	if err != nil {
		return Config{}, fmt.Errorf("read config: %w", err)
	}
	var cfg Config
	decoder := json.NewDecoder(bytes.NewReader(raw))
	decoder.DisallowUnknownFields()
	if err := decoder.Decode(&cfg); err != nil {
		return Config{}, fmt.Errorf("invalid configuration JSON: %w", err)
	}
	if decoder.Decode(new(any)) != io.EOF {
		return Config{}, fmt.Errorf("configuration must contain one JSON object")
	}
	return cfg, nil
}

func (cfg Config) timeout() time.Duration {
	if cfg.AttemptTimeoutMS == 0 {
		return DefaultTry
	}
	return time.Duration(cfg.AttemptTimeoutMS) * time.Millisecond
}

func (cfg Config) totalTimeout() time.Duration {
	if cfg.TotalTimeoutMS == 0 {
		return TotalTimeout
	}
	return time.Duration(cfg.TotalTimeoutMS) * time.Millisecond
}

func (cfg Config) validate() error {
	if cfg.RateLimit.RequestsPerSecond < 0 || cfg.RateLimit.Burst < 0 ||
		(cfg.RateLimit.RequestsPerSecond == 0 && cfg.RateLimit.Burst != 0) {
		return fmt.Errorf("rate_limit requires a positive requests_per_second and an optional positive burst")
	}
	if cfg.TotalTimeoutMS < 0 || cfg.TotalTimeoutMS > 600000 {
		return fmt.Errorf("total_timeout_ms must be between 0 and 600000")
	}
	if cfg.AttemptTimeoutMS < 0 || cfg.AttemptTimeoutMS > int(cfg.totalTimeout()/time.Millisecond) {
		return fmt.Errorf("attempt_timeout_ms must be between 0 and %d", cfg.totalTimeout()/time.Millisecond)
	}
	if len(cfg.Models) == 0 {
		return fmt.Errorf("configure at least one logical model")
	}
	models := make(map[string]bool)
	for _, model := range cfg.Models {
		if !identifier.MatchString(model.ID) || models[model.ID] {
			return fmt.Errorf("model IDs must be valid and unique")
		}
		models[model.ID] = true
		if len(model.Servers) == 0 {
			return fmt.Errorf("model %s has no servers", model.ID)
		}
		servers := make(map[string]bool)
		for _, server := range model.Servers {
			if !identifier.MatchString(server.ID) || servers[server.ID] {
				return fmt.Errorf("server IDs for model %s must be valid and unique", model.ID)
			}
			servers[server.ID] = true
			if strings.TrimSpace(server.UpstreamModel) == "" {
				return fmt.Errorf("server %s: upstream_model is required", server.ID)
			}
			base, err := url.Parse(server.BaseURL)
			if err != nil || base.Hostname() == "" || base.User != nil ||
				base.ForceQuery || base.RawQuery != "" || base.Fragment != "" ||
				(base.Scheme != "http" && base.Scheme != "https") {
				return fmt.Errorf("server %s: expected an HTTP(S) base URL without credentials, query or fragment", server.ID)
			}
			if port := base.Port(); port != "" {
				number, err := strconv.Atoi(port)
				if err != nil || number < 1 || number > 65535 {
					return fmt.Errorf("server %s: invalid port", server.ID)
				}
			}
			if server.LoadURL != "" {
				loadURL, err := url.Parse(server.LoadURL)
				if err != nil || loadURL.Host != base.Host || loadURL.Scheme != base.Scheme ||
					loadURL.User != nil || loadURL.RawQuery != "" || loadURL.Fragment != "" {
					return fmt.Errorf("server %s: load_url must match the server origin", server.ID)
				}
			}
			if server.APIKeyEnv != "" {
				if base.Scheme != "https" && !net.ParseIP(base.Hostname()).IsLoopback() {
					return fmt.Errorf("server %s: use HTTPS when sending a key beyond loopback", server.ID)
				}
				if !envName.MatchString(server.APIKeyEnv) {
					return fmt.Errorf("server %s: invalid api_key_env name", server.ID)
				}
				if !validToken(os.Getenv(server.APIKeyEnv)) {
					return fmt.Errorf("server %s: set %s to a valid API key", server.ID, server.APIKeyEnv)
				}
			}
		}
	}
	return nil
}

func validToken(token string) bool {
	if token == "" {
		return false
	}
	for _, char := range token {
		if char < 33 || char > 126 {
			return false
		}
	}
	return true
}
