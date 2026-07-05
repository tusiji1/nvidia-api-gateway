package gateway

import (
	"bufio"
	"bytes"
	"fmt"
	"net"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"nvidia-api-gateway/pkg/middleware"
	"nvidia-api-gateway/pkg/models"

	"github.com/gofiber/fiber/v2"
)

func TestHandleChatCompletionsStreamsBeforeUpstreamEOF(t *testing.T) {
	const upstreamTailDelay = 800 * time.Millisecond
	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "text/event-stream")
		w.WriteHeader(http.StatusOK)
		_, _ = fmt.Fprint(w, "data: {\"choices\":[{\"delta\":{\"content\":\"first\"}}]}\n\n")
		if flusher, ok := w.(http.Flusher); ok {
			flusher.Flush()
		}
		time.Sleep(upstreamTailDelay)
		_, _ = fmt.Fprint(w, "data: [DONE]\n\n")
	}))
	defer upstream.Close()

	sched := prepareGatewayTestState(t, upstream.URL+"/v1", []testAPIKey{{Name: "NVIDIA-01", Plaintext: "good-key", Weight: 1, Status: APIKeyStatusActive}})
	gw := NewGateway(sched, nil, middleware.NewUsageTracker(nil))
	app := fiber.New(fiber.Config{DisableStartupMessage: true})
	app.Post("/v1/chat/completions", func(c *fiber.Ctx) error {
		c.Locals("masterKey", &models.MasterKey{ID: 1, Quota: -1})
		return gw.HandleChatCompletions(c)
	})

	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen: %v", err)
	}
	serverErr := make(chan error, 1)
	go func() {
		serverErr <- app.Listener(ln)
	}()
	t.Cleanup(func() {
		_ = app.Shutdown()
		select {
		case err := <-serverErr:
			if err != nil {
				t.Logf("fiber listener stopped: %v", err)
			}
		case <-time.After(time.Second):
			t.Log("fiber listener did not stop within 1s")
		}
	})

	body := []byte(`{"model":"meta/llama-3.1-8b-instruct","messages":[{"role":"user","content":"hello"}],"stream":true}`)
	req, err := http.NewRequest(http.MethodPost, "http://"+ln.Addr().String()+"/v1/chat/completions", bytes.NewReader(body))
	if err != nil {
		t.Fatalf("new request: %v", err)
	}
	req.Header.Set("Content-Type", "application/json")

	startedAt := time.Now()
	client := &http.Client{Timeout: 3 * time.Second}
	resp, err := client.Do(req)
	if err != nil {
		t.Fatalf("request failed: %v", err)
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("expected 200, got %d", resp.StatusCode)
	}

	reader := bufio.NewReader(resp.Body)
	var firstDataAt time.Duration
	for {
		line, err := reader.ReadString('\n')
		if err != nil {
			t.Fatalf("read first stream line: %v", err)
		}
		if strings.HasPrefix(strings.TrimSpace(line), "data:") {
			firstDataAt = time.Since(startedAt)
			break
		}
	}
	if firstDataAt >= upstreamTailDelay/2 {
		t.Fatalf("first stream chunk arrived after %s; response was likely buffered until upstream EOF", firstDataAt)
	}
}
