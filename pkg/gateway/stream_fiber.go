package gateway

import (
	"context"
	"io"
	"net/http"

	"github.com/gofiber/fiber/v2"
)

type pipeResponseWriter struct {
	header http.Header
	w      *io.PipeWriter
	status int
}

func newPipeResponseWriter(w *io.PipeWriter) *pipeResponseWriter {
	return &pipeResponseWriter{header: make(http.Header), w: w}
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

func streamSSEFromFiber(c *fiber.Ctx, run func(context.Context, http.ResponseWriter)) error {
	c.Set("Content-Type", "text/event-stream")
	c.Set("Cache-Control", "no-cache")
	c.Set("Connection", "keep-alive")
	c.Set("X-Accel-Buffering", "no")
	c.Status(http.StatusOK)
	c.Context().Response.ImmediateHeaderFlush = true

	reader, writer := io.Pipe()
	ctx, cancel := context.WithCancel(context.Background())
	go func() {
		defer cancel()
		defer writer.Close()
		run(ctx, newPipeResponseWriter(writer))
	}()
	c.Context().SetBodyStream(&cancelOnCloseReader{PipeReader: reader, cancel: cancel}, -1)
	return nil
}

var _ http.ResponseWriter = (*pipeResponseWriter)(nil)
var _ http.Flusher = (*pipeResponseWriter)(nil)
