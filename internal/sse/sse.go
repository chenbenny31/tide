// Package sse implements TIDE's Server-Sent Events wire format (design doc §10).
//
// The same format is used on both streaming hops: agent -> gateway and
// gateway -> client. Each event is exactly
//
//	event: <name>\ndata: <one-line JSON>\n\n
//
// flushed immediately. There are no comments, keep-alive pings or id: lines.
// A stream carries zero or more "token" events and then exactly one "done" or
// "error", after which the server closes it.
package sse

import (
	"bufio"
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"strings"
	"sync"
)

// ErrNoFlush is returned by NewWriter when the ResponseWriter cannot flush.
var ErrNoFlush = errors.New("sse: response writer does not implement http.Flusher")

// Writer writes SSE events to an HTTP response. It is safe for concurrent use.
type Writer struct {
	mu sync.Mutex
	w  http.ResponseWriter
	f  http.Flusher
}

// NewWriter sets the SSE response headers, writes status 200 and flushes, so the
// client sees the headers before the first event. Set any extra headers (for
// example X-Tide-Replica) on w before calling it. It fails if w cannot flush,
// and in that case writes nothing.
func NewWriter(w http.ResponseWriter) (*Writer, error) {
	f, ok := w.(http.Flusher)
	if !ok {
		return nil, ErrNoFlush
	}
	h := w.Header()
	h.Set("Content-Type", "text/event-stream")
	h.Set("Cache-Control", "no-cache")
	h.Set("Connection", "keep-alive")
	h.Set("X-Accel-Buffering", "no")
	w.WriteHeader(http.StatusOK)
	f.Flush()
	return &Writer{w: w, f: f}, nil
}

// Send JSON-encodes v as the data line of one event named event and flushes it.
// v may be a json.RawMessage to relay an event received from upstream; it is
// compacted onto one line.
func (s *Writer) Send(event string, v any) error {
	if event == "" || strings.ContainsAny(event, "\r\n") {
		return fmt.Errorf("sse: invalid event name %q", event)
	}
	data, err := json.Marshal(v)
	if err != nil {
		return fmt.Errorf("sse: encode %s: %w", event, err)
	}
	// json.Marshal never emits raw newlines, so data is one line.
	buf := make([]byte, 0, len("event: \ndata: \n\n")+len(event)+len(data))
	buf = append(buf, "event: "...)
	buf = append(buf, event...)
	buf = append(buf, "\ndata: "...)
	buf = append(buf, data...)
	buf = append(buf, "\n\n"...)

	s.mu.Lock()
	defer s.mu.Unlock()
	if _, err := s.w.Write(buf); err != nil {
		return err
	}
	s.f.Flush()
	return nil
}

// maxLine bounds one SSE line. TIDE events are a few dozen bytes.
const maxLine = 1 << 20

// Reader parses an SSE stream. It accepts the strict TIDE format and, to be
// robust, the general WHATWG rules: CRLF line endings, ":" comment lines,
// unknown fields (ignored), several data lines (joined with "\n"), and an event
// without a name (reported as "message").
type Reader struct {
	sc *bufio.Scanner
}

// NewReader returns a Reader over r.
func NewReader(r io.Reader) *Reader {
	sc := bufio.NewScanner(r)
	sc.Buffer(make([]byte, 0, 4096), maxLine)
	return &Reader{sc: sc}
}

// Next returns the next event. It returns io.EOF when the stream ends cleanly
// between events, io.ErrUnexpectedEOF when it ends in the middle of one, and the
// underlying read error otherwise (for example a cancelled request context).
func (r *Reader) Next() (event string, data []byte, err error) {
	var lines [][]byte
	started := false
	for r.sc.Scan() {
		line := bytes.TrimSuffix(r.sc.Bytes(), []byte{'\r'})
		if len(line) == 0 {
			if !started {
				continue // blank lines between events
			}
			if event == "" {
				event = "message"
			}
			return event, bytes.Join(lines, []byte{'\n'}), nil
		}
		if line[0] == ':' {
			continue // comment
		}
		field, value, _ := bytes.Cut(line, []byte{':'})
		value = bytes.TrimPrefix(value, []byte{' '})
		switch string(field) {
		case "event":
			event = string(value)
			started = true
		case "data":
			lines = append(lines, append([]byte(nil), value...))
			started = true
		}
	}
	if err := r.sc.Err(); err != nil {
		return "", nil, err
	}
	if started {
		return "", nil, io.ErrUnexpectedEOF
	}
	return "", nil, io.EOF
}
