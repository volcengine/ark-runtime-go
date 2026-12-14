// Copyright (c) 2026 ByteDance Ltd. and/or its affiliates.
// SPDX-License-Identifier: Apache-2.0

package session

import (
	"encoding/json"
	"io"
	"strings"
	"testing"

	"github.com/volcengine/ark-runtime-go/arkruntime/utils"
)

func TestMalformedTurnIDPreservesEventDispatch(t *testing.T) {
	for _, raw := range []string{
		`{"turn_id":17,"type":"agent.message","content":[{"type":"text","text":"ok"}]}`,
		`{"type":"agent.message","content":[{"type":"text","text":"ok"}],"turn_id":{}}`,
	} {
		var page ListSessionEventsResponse
		if err := json.Unmarshal([]byte(`{"data":[`+raw+`]}`), &page); err != nil {
			t.Fatal(err)
		}
		decoder := NewStreamDecoder(utils.NewEventStreamDecoder(io.NopCloser(strings.NewReader("data: " + raw + "\n\n"))))
		if !decoder.Next() {
			t.Fatalf("missing frame: %v", decoder.Err())
		}
		frame := decoder.Event()
		if strings.TrimSpace(string(frame.RawPayload)) != raw {
			t.Fatalf("raw payload changed: %s", frame.RawPayload)
		}
		for _, event := range []ManagedAgentsSessionEvent{page.Events[0], frame.Data} {
			message, ok := event.(*ManagedAgentsAgentMessageEvent)
			if !ok || message.GetTurnID().IsSet() || len(message.Content) != 1 || message.Content[0].Text != "ok" {
				t.Fatalf("unexpected event %T: %+v", event, event)
			}
		}
	}
}
