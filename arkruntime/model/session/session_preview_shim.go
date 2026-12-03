// Copyright (c) 2026 ByteDance Ltd. and/or its affiliates.
// SPDX-License-Identifier: Apache-2.0

package session

import "encoding/json"

// This file carries the typed models for the `event_start` / `event_delta`
// SSE preview frames (opt-in via the `event_deltas` query param on the
// stream endpoints). The wire shapes mirror
// ManagedAgentsStreamPreviewEvent in the OpenAPI spec; ogen can't emit
// them because the SSE response body is an opaque byte stream, so —
// like the other stream variants — they are hand-written here and
// dispatched by decodeSessionEvent in session_stream_shim.go.

// ---- event_start payloads -------------------------------------------------

// ManagedAgentsStartEventPreview is the tagged union carried by
// [ManagedAgentsStartEvent.Event]. The wire `type` discriminator decides
// the concrete variant; type-assert on ManagedAgentsAgentMessagePreview /
// ManagedAgentsAgentThinkingPreview. An unrecognized variant comes back
// as *ManagedAgentsUnknownStartEventPreview with the raw JSON preserved.
type ManagedAgentsStartEventPreview interface {
	isStartEventPreview()
}

// ManagedAgentsAgentMessagePreview marks the start of a streamed
// agent.message event. ID ties the preview to the later
// event_delta.event_id values and the final buffered agent.message.id.
type ManagedAgentsAgentMessagePreview struct {
	ID   string `json:"id"`
	Type string `json:"type"`
}

func (*ManagedAgentsAgentMessagePreview) isStartEventPreview() {}

// ManagedAgentsAgentThinkingPreview marks the start of a streamed
// agent.thinking event. Same id linkage as AgentMessagePreview.
type ManagedAgentsAgentThinkingPreview struct {
	ID   string `json:"id"`
	Type string `json:"type"`
}

func (*ManagedAgentsAgentThinkingPreview) isStartEventPreview() {}

// ManagedAgentsUnknownStartEventPreview is what [ManagedAgentsStartEvent]
// carries when the server adds a preview variant this SDK version does
// not know about yet.
type ManagedAgentsUnknownStartEventPreview struct {
	Type       string
	RawPayload []byte
}

func (*ManagedAgentsUnknownStartEventPreview) isStartEventPreview() {}

// ---- event_delta payloads -------------------------------------------------

// ManagedAgentsDeltaTextBlock is one text fragment of a streamed event.
// Same wire shape as the text block in the final buffered event's
// content list.
type ManagedAgentsDeltaTextBlock struct {
	Type string `json:"type"`
	Text string `json:"text"`
}

// ManagedAgentsDeltaContent is the `content_delta` payload of
// [ManagedAgentsDeltaEvent.Delta]. Index is the slot in the final
// event's content list: a new index inserts, a seen index appends text.
// The agent loop always writes it today; the spec keeps it optional for
// historical frames.
type ManagedAgentsDeltaContent struct {
	Type    string                      `json:"type"`
	Content ManagedAgentsDeltaTextBlock `json:"content"`
	Index   *int32                      `json:"index,omitempty"`
}

// ---- Preview frames --------------------------------------------------------

// ManagedAgentsStartEvent opens the streamed preview of one buffered
// event. Only emitted on streams opted in via `event_deltas`; the frame
// carries no top-level id / processed_at and does not enter event
// history. The same-id buffered event (or span.model_request_end if the
// model request ends mid-flight) closes the preview.
type ManagedAgentsStartEvent struct {
	sessionEventBase
	Event ManagedAgentsStartEventPreview `json:"event"`
}

// UnmarshalJSON decodes the `event` tagged union into its concrete
// preview variant, keyed on the inner `type` discriminator.
func (e *ManagedAgentsStartEvent) UnmarshalJSON(b []byte) error {
	var wire struct {
		Type  string          `json:"type"`
		Event json.RawMessage `json:"event"`
	}
	if err := json.Unmarshal(b, &wire); err != nil {
		return err
	}
	e.EventType = wire.Type
	if len(wire.Event) == 0 {
		return nil
	}
	var peek struct {
		Type string `json:"type"`
	}
	if err := json.Unmarshal(wire.Event, &peek); err != nil {
		return err
	}
	switch peek.Type {
	case "agent.message":
		var v ManagedAgentsAgentMessagePreview
		if err := json.Unmarshal(wire.Event, &v); err != nil {
			return err
		}
		e.Event = &v
	case "agent.thinking":
		var v ManagedAgentsAgentThinkingPreview
		if err := json.Unmarshal(wire.Event, &v); err != nil {
			return err
		}
		e.Event = &v
	default:
		e.Event = &ManagedAgentsUnknownStartEventPreview{
			Type:       peek.Type,
			RawPayload: append([]byte(nil), wire.Event...),
		}
	}
	return nil
}

// ManagedAgentsDeltaEvent is one best-effort content increment of a
// streamed event. Correlate with the earlier
// [ManagedAgentsStartEvent] via EventID and accumulate text per
// (EventID, Delta.Index). Like event_start it carries no top-level id /
// processed_at and does not enter event history.
type ManagedAgentsDeltaEvent struct {
	sessionEventBase
	Delta   ManagedAgentsDeltaContent `json:"delta"`
	EventID string                    `json:"event_id"`
}
