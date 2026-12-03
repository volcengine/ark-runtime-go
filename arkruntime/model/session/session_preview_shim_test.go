// Copyright (c) 2026 ByteDance Ltd. and/or its affiliates.
// SPDX-License-Identifier: Apache-2.0

package session

import "testing"

const (
	testEventStart = "event_start"
	testEventDelta = "event_delta"
	testAgentMsg   = "agent.message"
	testAgentThink = "agent.thinking"
	testPreviewID  = "sevt-1"
)

func TestDecodeSessionEvent_PreviewFrames(t *testing.T) {
	t.Run("event_start agent.message", func(t *testing.T) {
		raw := []byte(`{"type":"` + testEventStart + `","event":{"type":"` + testAgentMsg + `","id":"` + testPreviewID + `"}}`)
		got := decodeSessionEvent(raw)
		start, ok := got.(*ManagedAgentsStartEvent)
		if !ok {
			t.Fatalf("got %T, want *ManagedAgentsStartEvent", got)
		}
		if start.Type() != testEventStart {
			t.Fatalf("Type() = %q, want %s", start.Type(), testEventStart)
		}
		if start.GetID() != "" {
			t.Fatalf("preview frames carry no top-level id, got %q", start.GetID())
		}
		msg, ok := start.Event.(*ManagedAgentsAgentMessagePreview)
		if !ok {
			t.Fatalf("Event = %T, want *ManagedAgentsAgentMessagePreview", start.Event)
		}
		if msg.ID != testPreviewID || msg.Type != testAgentMsg {
			t.Fatalf("preview = %+v", msg)
		}
	})

	t.Run("event_start agent.thinking", func(t *testing.T) {
		raw := []byte(`{"type":"` + testEventStart + `","event":{"type":"` + testAgentThink + `","id":"sevt-2"}}`)
		got := decodeSessionEvent(raw)
		start := got.(*ManagedAgentsStartEvent)
		if _, ok := start.Event.(*ManagedAgentsAgentThinkingPreview); !ok {
			t.Fatalf("Event = %T, want *ManagedAgentsAgentThinkingPreview", start.Event)
		}
	})

	t.Run("event_start unknown preview variant", func(t *testing.T) {
		raw := []byte(`{"type":"` + testEventStart + `","event":{"type":"agent.image","id":"sevt-3"}}`)
		got := decodeSessionEvent(raw)
		start := got.(*ManagedAgentsStartEvent)
		unk, ok := start.Event.(*ManagedAgentsUnknownStartEventPreview)
		if !ok {
			t.Fatalf("Event = %T, want *ManagedAgentsUnknownStartEventPreview", start.Event)
		}
		if unk.Type != "agent.image" || len(unk.RawPayload) == 0 {
			t.Fatalf("unknown preview = %+v", unk)
		}
	})

	t.Run("event_delta", func(t *testing.T) {
		raw := []byte(`{"type":"` + testEventDelta + `","event_id":"` + testPreviewID + `","delta":{"type":"content_delta","index":2,"content":{"type":"text","text":"hello"}}}`)
		got := decodeSessionEvent(raw)
		d, ok := got.(*ManagedAgentsDeltaEvent)
		if !ok {
			t.Fatalf("got %T, want *ManagedAgentsDeltaEvent", got)
		}
		if d.EventID != testPreviewID {
			t.Fatalf("EventID = %q", d.EventID)
		}
		if d.Delta.Type != "content_delta" || d.Delta.Content.Text != "hello" {
			t.Fatalf("Delta = %+v", d.Delta)
		}
		if d.Delta.Index == nil || *d.Delta.Index != 2 {
			t.Fatalf("Delta.Index = %v, want 2", d.Delta.Index)
		}
	})

	t.Run("event_delta without index", func(t *testing.T) {
		raw := []byte(`{"type":"` + testEventDelta + `","event_id":"` + testPreviewID + `","delta":{"type":"content_delta","content":{"type":"text","text":"hi"}}}`)
		got := decodeSessionEvent(raw)
		d := got.(*ManagedAgentsDeltaEvent)
		if d.Delta.Index != nil {
			t.Fatalf("Index = %v, want nil", *d.Delta.Index)
		}
	})
}

func TestURLQuerySessionEventsStream(t *testing.T) {
	t.Run("nil params", func(t *testing.T) {
		q, err := URLQuerySessionEventsStream(nil)
		if err != nil || len(q) != 0 {
			t.Fatalf("nil params: q=%v err=%v", q, err)
		}
	})

	t.Run("repeated event_deltas", func(t *testing.T) {
		q, err := URLQuerySessionEventsStream(&SessionEventsStreamEventsParams{
			EventDeltas: []string{testAgentMsg, testAgentThink},
		})
		if err != nil {
			t.Fatalf("Marshal: %v", err)
		}
		got := q["event_deltas"]
		if len(got) != 2 || got[0] != testAgentMsg || got[1] != testAgentThink {
			t.Fatalf("event_deltas = %v", got)
		}
	})

	t.Run("thread stream repeated event_deltas", func(t *testing.T) {
		q, err := URLQuerySessionThreadEventsStream(&SessionThreadsStreamEventsParams{
			EventDeltas: []string{testAgentMsg, testAgentThink},
		})
		if err != nil {
			t.Fatalf("Marshal: %v", err)
		}
		got := q["event_deltas"]
		if len(got) != 2 || got[0] != testAgentMsg || got[1] != testAgentThink {
			t.Fatalf("event_deltas = %v", got)
		}
	})
}
