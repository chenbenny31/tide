package replay

import (
	"bufio"
	"io"
	"strings"
)

// sseEvent is one Server-Sent Event as read off the wire.
type sseEvent struct {
	Name string
	Data string
}

// sseReader reads the §10 wire format ("event: <name>\ndata: <json>\n\n").
// It follows the WHATWG rules TIDE uses: multiple data lines are joined with
// "\n", lines starting with ":" are comments, and an event without a name is
// "message".
//
// SPEC-GAP(§10): internal/sse (WS4) will own the writer. The replayer only needs a
// reader, which WS4 does not plan to ship, so it lives here.
type sseReader struct {
	sc *bufio.Scanner
}

func newSSEReader(r io.Reader) *sseReader {
	sc := bufio.NewScanner(r)
	sc.Buffer(make([]byte, 0, 4096), 1<<20)
	return &sseReader{sc: sc}
}

// Next returns the next event, or io.EOF when the stream ends cleanly between
// events, or io.ErrUnexpectedEOF when it ends in the middle of one.
func (s *sseReader) Next() (sseEvent, error) {
	var ev sseEvent
	var data []string
	started := false
	for s.sc.Scan() {
		line := strings.TrimSuffix(s.sc.Text(), "\r")
		if line == "" {
			if !started {
				continue
			}
			if ev.Name == "" {
				ev.Name = "message"
			}
			ev.Data = strings.Join(data, "\n")
			return ev, nil
		}
		if strings.HasPrefix(line, ":") {
			continue
		}
		field, value, _ := strings.Cut(line, ":")
		value = strings.TrimPrefix(value, " ")
		started = true
		switch field {
		case "event":
			ev.Name = value
		case "data":
			data = append(data, value)
		}
	}
	if err := s.sc.Err(); err != nil {
		return sseEvent{}, err
	}
	if started {
		return sseEvent{}, io.ErrUnexpectedEOF
	}
	return sseEvent{}, io.EOF
}
