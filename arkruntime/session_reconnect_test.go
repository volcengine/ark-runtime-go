// Copyright (c) 2026 ByteDance Ltd. and/or its affiliates.
// SPDX-License-Identifier: Apache-2.0

package arkruntime

import (
	"context"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"sync/atomic"
	"testing"
	"time"

	"github.com/volcengine/ark-runtime-go/arkruntime/model/session"
)

func TestSessionReconnect(t *testing.T) {
	for _, end := range []string{": server draining, reconnect\n\ndata: [DONE]\n\n", "", "data: partial"} {
		t.Run(end, func(t *testing.T) {
			var calls atomic.Int32
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				w.Header().Set("Content-Type", "text/event-stream; charset=utf-8")
				if r.URL.Query().Get("event_deltas") != "agent.message" || r.Header.Get("X-Test") != "ok" {
					t.Error("lost options")
				}
				switch calls.Add(1) {
				case 1:
					_, _ = io.WriteString(w, ": ready\n\n: heartbeat\n\ndata: {\"type\":\"future.event\",\"id\":\"e1\"}\n\n"+end)
				case 2:
					w.WriteHeader(503)
				default:
					_, _ = io.WriteString(w, "data: {\"type\":\"session.deleted\"}\n\n")
				}
			}))
			defer server.Close()
			client := NewClientWithApiKey("key", WithBaseUrl(server.URL))
			var ids []string
			stream, err := client.StreamSessionEventsWithParams(context.Background(), "s",
				&session.SessionEventsStreamEventsParams{EventDeltas: []string{"agent.message"}},
				WithCustomHeader("X-Test", "ok"),
				WithOnReconnect(func(id string) { ids = append(ids, id) }))
			if err != nil {
				t.Fatal(err)
			}
			defer stream.Close()
			if !stream.Next() || stream.Event().Type != "future.event" || len(ids) != 0 {
				t.Fatal("first event", stream.Err())
			}
			if !stream.Next() || stream.Event().Type != "session.deleted" || len(ids) != 1 || ids[0] != "e1" {
				t.Fatal("reconnect", ids, stream.Err())
			}
			if stream.Next() || stream.Err() != nil || calls.Load() != 3 {
				t.Fatal(calls.Load(), stream.Err())
			}
		})
	}
}

func TestSessionReconnectStops(t *testing.T) {
	var calls atomic.Int32
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "text/event-stream; charset=utf-8")
		if calls.Add(1) == 4 {
			w.WriteHeader(401)
		}
	}))
	defer server.Close()
	client := NewClientWithApiKey("key", WithBaseUrl(server.URL))
	open := func(opts ...requestOption) *session.StreamDecoder {
		s, err := client.StreamSessionEvents(context.Background(), "s", opts...)
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = s.Close() })
		return s
	}
	s := open(WithAutoReconnect(false))
	if s.Next() || s.Err() != nil || calls.Load() != 1 {
		t.Fatal(s.Err())
	}
	s = open()
	done := make(chan bool, 1)
	go func() { done <- s.Next() }()
	_ = s.Close()
	select {
	case more := <-done:
		if more || !errors.Is(s.Err(), context.Canceled) || calls.Load() != 2 {
			t.Fatal(s.Err())
		}
	case <-time.After(time.Second):
		t.Fatal("close did not cancel retry")
	}
	s = open()
	if s.Next() || s.Err() == nil || calls.Load() != 4 {
		t.Fatal(s.Err())
	}
	s = open()
	if s.Next() || s.Err() == nil || calls.Load() != 8 {
		t.Fatal(s.Err())
	}
}

func TestSessionReconnectKeepsSubscriptionOptions(t *testing.T) {
	var calls atomic.Int32
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "text/event-stream; charset=utf-8")
		n := calls.Add(1)
		want := "A"
		if n == 2 {
			want = "B"
		}
		if project, custom := r.Header.Get("X-Project-Name"), r.Header.Get("X-Custom"); project != want || custom != want {
			t.Errorf("request %d project=%q custom=%q, want %q", n, project, custom, want)
		}
		if n == 1 {
			_, _ = io.WriteString(w, ": server draining, reconnect\n\n")
			return
		}
		_, _ = io.WriteString(w, "data: [DONE]\n\n")
	}))
	defer server.Close()
	client := NewClientWithApiKey("key", WithBaseUrl(server.URL))
	headers := map[string]string{"X-Custom": "A"}
	opts := make([]requestOption, 2, 8)
	opts[0], opts[1] = WithProjectName("A"), WithCustomHeaders(headers)
	first, err := client.StreamSessionEvents(context.Background(), "s", opts...)
	if err != nil {
		t.Fatal(err)
	}
	defer first.Close()
	opts[0] = WithProjectName("B")
	headers["X-Custom"] = "B"
	second, err := client.StreamSessionEvents(context.Background(), "other", opts...)
	if err != nil {
		t.Fatal(err)
	}
	defer second.Close()
	if first.Next() || first.Err() != nil || calls.Load() != 3 {
		t.Fatal(first.Err(), calls.Load())
	}
}

func TestSessionReconnectRejectsInvalidStream(t *testing.T) {
	var calls atomic.Int32
	var limited atomic.Int64
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch calls.Add(1) {
		case 1:
			w.Header().Set("Content-Type", "text/event-stream")
		case 2:
			limited.Store(time.Now().UnixNano())
			w.Header().Set("Retry-After", "0.6")
			w.WriteHeader(http.StatusTooManyRequests)
		case 3:
			if time.Since(time.Unix(0, limited.Load())) < 600*time.Millisecond {
				t.Error("retried before Retry-After")
			}
			w.Header().Set("Content-Type", "text/html")
			_, _ = io.WriteString(w, "not a stream")
		}
	}))
	defer server.Close()
	client := NewClientWithApiKey("key", WithBaseUrl(server.URL))
	s, err := client.StreamSessionEvents(context.Background(), "s", WithOnReconnect(func(string) { t.Error("callback after invalid handshake") }))
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()
	if s.Next() || s.Err() == nil || calls.Load() != 3 {
		t.Fatal(s.Err(), calls.Load())
	}
}
