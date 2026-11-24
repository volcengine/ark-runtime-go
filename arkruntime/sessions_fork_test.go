// Copyright (c) 2026 ByteDance Ltd. and/or its affiliates.
// SPDX-License-Identifier: Apache-2.0

package arkruntime

import (
	"context"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"reflect"
	"testing"

	"github.com/volcengine/ark-runtime-go/arkruntime/model/session"
)

func TestForkSessionWire(t *testing.T) {
	const sourceSandboxID = "sbi-fork-source"
	for _, tc := range []struct {
		name, body string
		req        *session.ForkSessionRequest
	}{
		{"latest", "{}", &session.ForkSessionRequest{}},
		{"same instance", "{\"after_turn_id\":\"turn-source\",\"sandbox\":{\"sandbox_id\":\"" + sourceSandboxID + "\"}}", &session.ForkSessionRequest{AfterTurnID: session.NewOptString("turn-source"), Sandbox: session.NewOptSandboxBinding(session.SandboxBinding{SandboxID: sourceSandboxID})}},
		{"before", "{\"before_turn_id\":\"turn-source\"}", &session.ForkSessionRequest{BeforeTurnID: session.NewOptString("turn-source")}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			calls := 0
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				calls++
				if r.Method != http.MethodPost || r.URL.EscapedPath() != "/sessions/source%2Fone/fork" {
					t.Errorf("unexpected request: %s %s", r.Method, r.URL.EscapedPath())
				}
				if r.Header.Get("Authorization") != "Bearer test" {
					t.Error("missing bearer")
				}
				body, err := io.ReadAll(r.Body)
				if err != nil {
					t.Error(err)
					return
				}
				var got, want map[string]interface{}
				if err = json.Unmarshal(body, &got); err != nil {
					t.Error(err)
					return
				}
				if err = json.Unmarshal([]byte(tc.body), &want); err != nil {
					t.Error(err)
					return
				}
				if !reflect.DeepEqual(got, want) {
					t.Errorf("wire body %s; expected %s", body, tc.body)
				}
				w.Header().Set("Content-Type", "application/json")
				response := map[string]interface{}{
					"id":         "sesn-new",
					"type":       session.SessionTypeSession,
					"status":     "idle",
					"agent":      map[string]interface{}{},
					"created_at": "2026-11-13T00:00:00Z", "updated_at": "2026-11-13T00:00:00Z",
					"sandbox":     map[string]interface{}{"sandbox_id": sourceSandboxID},
					"forked_from": map[string]interface{}{"session_id": "source/one", "after_turn_id": "turn-source"},
				}
				if err := json.NewEncoder(w).Encode(response); err != nil {
					t.Error(err)
				}
			}))
			defer server.Close()
			client := NewClientWithApiKey("test", WithBaseUrl(server.URL))
			out, err := client.ForkSession(context.Background(), "source/one", tc.req)
			if err != nil {
				t.Fatal(err)
			}
			if out.ID != "sesn-new" || !out.Sandbox.Set || out.Sandbox.Value.SandboxID != sourceSandboxID || !out.ForkedFrom.Set || out.ForkedFrom.Value.SessionID != "source/one" || out.ForkedFrom.Value.AfterTurnID.Value != "turn-source" {
				t.Fatalf("lost source binding or boundary: %+v", out)
			}
			if _, err := client.ForkSession(context.Background(), "", tc.req); err == nil {
				t.Error("empty ID accepted")
			}
			if _, err := client.ForkSession(context.Background(), "source/one", nil); err == nil {
				t.Error("nil body accepted")
			}
			if calls != 1 {
				t.Errorf("unexpected requests: %d", calls)
			}
		})
	}
}
