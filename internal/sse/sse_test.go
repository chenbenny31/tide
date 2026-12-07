package sse

import (
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"tide/internal/api"
)

// TestSSERoundTrip writes the example stream from §10 through a real HTTP
// server and reads it back with Reader.
func TestSSERoundTrip(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set(api.HeaderReplica, "r-0002")
		sw, err := NewWriter(w)
		if err != nil {
			t.Errorf("NewWriter: %v", err)
			return
		}
		for i := 0; i < 2; i++ {
			if err := sw.Send(api.EventToken, api.TokenEvent{Index: i}); err != nil {
				t.Errorf("Send token: %v", err)
			}
		}
		if err := sw.Send(api.EventDone, api.DoneEvent{Tokens: 2, ReplicaID: "r-0002"}); err != nil {
			t.Errorf("Send done: %v", err)
		}
	}))
	defer srv.Close()

	resp, err := http.Get(srv.URL)
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()

	if resp.StatusCode != http.StatusOK {
		t.Fatalf("status %d", resp.StatusCode)
	}
	for k, want := range map[string]string{
		"Content-Type":      "text/event-stream",
		"Cache-Control":     "no-cache",
		"Connection":        "keep-alive",
		"X-Accel-Buffering": "no",
		api.HeaderReplica:   "r-0002",
	} {
		if got := resp.Header.Get(k); got != want {
			t.Errorf("header %s = %q, want %q", k, got, want)
		}
	}

	rd := NewReader(resp.Body)
	for i := 0; i < 2; i++ {
		ev, data, err := rd.Next()
		if err != nil {
			t.Fatalf("token %d: %v", i, err)
		}
		var tok api.TokenEvent
		if ev != api.EventToken || json.Unmarshal(data, &tok) != nil || tok.Index != i {
			t.Fatalf("token %d: got %q %s", i, ev, data)
		}
	}
	ev, data, err := rd.Next()
	if err != nil || ev != api.EventDone {
		t.Fatalf("done: %q %s %v", ev, data, err)
	}
	var done api.DoneEvent
	if err := json.Unmarshal(data, &done); err != nil || done != (api.DoneEvent{Tokens: 2, ReplicaID: "r-0002"}) {
		t.Fatalf("done payload %s", data)
	}
	if _, _, err := rd.Next(); err != io.EOF {
		t.Fatalf("after done: err = %v, want io.EOF", err)
	}
}

func TestSSEWireFormatExact(t *testing.T) {
	rec := httptest.NewRecorder()
	sw, err := NewWriter(rec)
	if err != nil {
		t.Fatal(err)
	}
	sw.Send(api.EventToken, api.TokenEvent{Index: 0})
	sw.Send(api.EventError, api.ErrorEvent{Code: api.ErrStreamBroken, Message: "x"})
	want := "event: token\ndata: {\"i\":0}\n\n" +
		"event: error\ndata: {\"code\":\"stream_broken\",\"message\":\"x\"}\n\n"
	if got := rec.Body.String(); got != want {
		t.Fatalf("wire =\n%q\nwant\n%q", got, want)
	}
	if !rec.Flushed {
		t.Fatal("writer did not flush")
	}
}

func TestSSERelayRawMessageCompacts(t *testing.T) {
	rec := httptest.NewRecorder()
	sw, _ := NewWriter(rec)
	if err := sw.Send(api.EventDone, json.RawMessage("{\n \"tokens\": 3 }")); err != nil {
		t.Fatal(err)
	}
	if got, want := rec.Body.String(), "event: done\ndata: {\"tokens\":3}\n\n"; got != want {
		t.Fatalf("got %q, want %q", got, want)
	}
	if err := sw.Send(api.EventDone, json.RawMessage("{not json")); err == nil {
		t.Fatal("invalid raw JSON accepted")
	}
	if err := sw.Send("bad\nname", 1); err == nil {
		t.Fatal("event name with newline accepted")
	}
}

type noFlush struct{ http.ResponseWriter }

func TestSSENewWriterNeedsFlusher(t *testing.T) {
	rec := httptest.NewRecorder()
	if _, err := NewWriter(noFlush{rec}); !errors.Is(err, ErrNoFlush) {
		t.Fatalf("err = %v, want ErrNoFlush", err)
	}
	if rec.Code != http.StatusOK || rec.Body.Len() != 0 || rec.Header().Get("Content-Type") != "" {
		t.Fatal("NewWriter wrote to the response before failing")
	}
}

func TestSSEReaderTolerantAndTruncated(t *testing.T) {
	in := ": comment\r\n\r\nid: 7\r\nevent: token\r\ndata: {\"i\":0}\r\n\r\n" +
		"data: a\ndata: b\n\n" +
		"event: done\ndata: {\"tok"
	rd := NewReader(strings.NewReader(in))

	ev, data, err := rd.Next()
	if err != nil || ev != "token" || string(data) != `{"i":0}` {
		t.Fatalf("first: %q %q %v", ev, data, err)
	}
	ev, data, err = rd.Next()
	if err != nil || ev != "message" || string(data) != "a\nb" {
		t.Fatalf("second: %q %q %v", ev, data, err)
	}
	if _, _, err = rd.Next(); err != io.ErrUnexpectedEOF {
		t.Fatalf("truncated: err = %v, want io.ErrUnexpectedEOF", err)
	}
}

func TestSSEReaderEmptyStream(t *testing.T) {
	if _, _, err := NewReader(strings.NewReader("\n\n")).Next(); err != io.EOF {
		t.Fatalf("err = %v, want io.EOF", err)
	}
}
