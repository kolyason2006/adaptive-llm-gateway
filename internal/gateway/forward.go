package gateway

import (
	"bytes"
	"context"
	"encoding/json"
	"io"
	"maps"
	"mime"
	"net/http"
	"strings"
)

func (g *Gateway) forward(ctx context.Context, w http.ResponseWriter, server ServerConfig, model string, payload map[string]json.RawMessage, stream bool) outcome {
	payload = maps.Clone(payload)
	payload["model"], _ = json.Marshal(server.UpstreamModel)
	if _, exists := payload["reasoning_effort"]; !exists && server.ReasoningEffort != "" {
		payload["reasoning_effort"], _ = json.Marshal(server.ReasoningEffort)
	}
	body, err := json.Marshal(payload)
	if err != nil {
		return invalid
	}
	response, result := g.openUpstream(ctx, server, body)
	if result != success {
		return result
	}
	defer response.Body.Close()
	if response.StatusCode >= 400 {
		// Compatible upstreams report validation errors in the same JSON API.
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(response.StatusCode)
		_, _ = io.Copy(w, io.LimitReader(response.Body, maxResponseBytes))
		return rejected
	}
	if response.StatusCode != http.StatusOK {
		return invalid
	}

	if stream {
		contentType, _, _ := mime.ParseMediaType(response.Header.Get("Content-Type"))
		if contentType != "text/event-stream" {
			return invalid
		}
		w.Header().Set("X-Backend-ID", server.ID)
		w.Header().Set("Content-Type", "text/event-stream")
		w.WriteHeader(http.StatusOK)
		controller := http.NewResponseController(w)
		if err := controller.Flush(); err != nil {
			return interrupted
		}
		buf := make([]byte, 32*1024)
		for {
			n, err := response.Body.Read(buf)
			if n > 0 {
				if _, writeErr := w.Write(buf[:n]); writeErr != nil || controller.Flush() != nil {
					return interrupted
				}
			}
			if err == io.EOF {
				return success
			}
			if err != nil {
				return interrupted
			}
		}
	}

	raw, err := io.ReadAll(io.LimitReader(response.Body, maxResponseBytes+1))
	if err != nil {
		return transportOutcome(ctx, err)
	}
	var reply map[string]json.RawMessage
	if len(raw) > maxResponseBytes || json.Unmarshal(raw, &reply) != nil || reply["choices"] == nil {
		return invalid
	}
	reply["model"], _ = json.Marshal(model)
	w.Header().Set("X-Backend-ID", server.ID)
	writeJSON(w, http.StatusOK, reply)
	return success
}

func (g *Gateway) openUpstream(ctx context.Context, server ServerConfig, body []byte) (*http.Response, outcome) {
	authorization := ""
	if server.key != "" {
		authorization = "Bearer " + server.key
	}
	response, err := g.postCompletion(ctx, server.BaseURL, authorization, body)
	if err != nil {
		return nil, transportOutcome(ctx, err)
	}
	if response.StatusCode == http.StatusTooManyRequests || response.StatusCode >= 500 {
		response.Body.Close()
		return nil, unavailable
	}
	return response, success
}

func (g *Gateway) postCompletion(ctx context.Context, baseURL, authorization string, body []byte) (*http.Response, error) {
	endpoint := strings.TrimRight(baseURL, "/") + "/chat/completions"
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, endpoint, bytes.NewReader(body))
	if err != nil {
		return nil, err
	}
	req.Header.Set("Content-Type", "application/json")
	if authorization != "" {
		req.Header.Set("Authorization", authorization)
	}
	return g.client.Do(req)
}
