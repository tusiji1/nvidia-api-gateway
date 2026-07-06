package gateway

import (
	"context"
	"io"
	"net/http"
	"sync"
	"time"

	"github.com/gofiber/fiber/v2"
)

type pipeResponseWriter struct {
	header         http.Header
	w              *io.PipeWriter
	mu             *sync.Mutex
	firstWrite     chan struct{}
	firstWriteOnce sync.Once
	status         int
}

func newPipeResponseWriter(w *io.PipeWriter, mu *sync.Mutex, firstWrite chan struct{}) *pipeResponseWriter {
	return &pipeResponseWriter{header: make(http.Header), w: w, mu: mu, firstWrite: firstWrite}
}

func (w *pipeResponseWriter) Header() http.Header {
	return w.header
}

func (w *pipeResponseWriter) WriteHeader(statusCode int) {
	if w.status == 0 {
		w.status = statusCode
	}
}

func (w *pipeResponseWriter) Write(p []byte) (int, error) {
	if w.status == 0 {
		w.status = http.StatusOK
	}
	w.firstWriteOnce.Do(func() { close(w.firstWrite) })
	if w.mu != nil {
		w.mu.Lock()
		defer w.mu.Unlock()
	}
	return w.w.Write(p)
}

func (w *pipeResponseWriter) Flush() {}

type cancelOnCloseReader struct {
	*io.PipeReader
	cancel context.CancelFunc
}

func (r *cancelOnCloseReader) Close() error {
	r.cancel()
	return r.PipeReader.Close()
}

func writePreStreamKeepAlive(ctx context.Context, writer *io.PipeWriter, mu *sync.Mutex, stop <-chan struct{}, interval time.Duration) {
	if interval <= 0 {
		return
	}
	ticker := time.NewTicker(interval)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-stop:
			return
		case <-ticker.C:
			if mu != nil {
				mu.Lock()
			}
			_, err := writer.Write([]byte(": keep-alive\n\n"))
			if mu != nil {
				mu.Unlock()
			}
			if err != nil {
				return
			}
		}
	}
}

func streamSSEFromFiber(c *fiber.Ctx, run func(context.Context, http.ResponseWriter)) error {
	cfg := loadSystemConfig()
	c.Set("Content-Type", "text/event-stream")
	c.Set("Cache-Control", "no-cache")
	c.Set("Connection", "keep-alive")
	c.Set("X-Accel-Buffering", "no")
	c.Status(http.StatusOK)
	c.Context().Response.ImmediateHeaderFlush = true

	reader, writer := io.Pipe()
	ctx, cancel := context.WithCancel(context.Background())
	writeMu := &sync.Mutex{}
	firstWrite := make(chan struct{})
	if cfg.StreamKeepAliveSec > 0 {
		go writePreStreamKeepAlive(ctx, writer, writeMu, firstWrite, time.Duration(cfg.StreamKeepAliveSec)*time.Second)
	}
	go func() {
		defer cancel()
		defer writer.Close()
		run(ctx, newPipeResponseWriter(writer, writeMu, firstWrite))
	}()
	c.Context().SetBodyStream(&cancelOnCloseReader{PipeReader: reader, cancel: cancel}, -1)
	return nil
}

var _ http.ResponseWriter = (*pipeResponseWriter)(nil)
var _ http.Flusher = (*pipeResponseWriter)(nil)
