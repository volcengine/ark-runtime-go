// Copyright (c) 2026 ByteDance Ltd. and/or its affiliates.
// SPDX-License-Identifier: Apache-2.0

package arkruntime

import (
	"context"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"testing"

	si "github.com/volcengine/ark-runtime-go/arkruntime/model/sandboxinstance"
)

func TestSandboxRenameOptionalFieldOnWire(t *testing.T) {
	for _, tc := range []struct {
		name    string
		value   si.OptString
		present bool
	}{
		{"omitted", si.OptString{}, false},
		{"rename", si.NewOptString("renamed-instance"), true},
		{"explicit-empty", si.NewOptString(""), true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			called := false
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				called = true
				if r.Method != "POST" || r.URL.Path != "/sandbox_instances/sbi-test" || r.Header.Get("Authorization") != sandboxTestBearer {
					t.Errorf("unexpected request route or auth")
				}
				var body map[string]json.RawMessage
				if err := json.NewDecoder(r.Body).Decode(&body); err != nil {
					t.Error(err)
				}
				raw, exists := body["name"]
				if exists != tc.present {
					t.Errorf("name presence=%v, want %v", exists, tc.present)
				}
				if exists {
					var value string
					if err := json.Unmarshal(raw, &value); err != nil || value != tc.value.Value {
						t.Errorf("unexpected name: %s", raw)
					}
				}
				if string(body["description"]) != `"description-kept"` {
					t.Errorf("description lost")
				}
				w.Header().Set("Content-Type", "application/json")
				_, _ = io.WriteString(w, sandboxWireResponse)
			}))
			defer server.Close()
			c := NewClientWithApiKey("test-key", WithBaseUrl(server.URL))
			out, err := c.UpdateSandboxInstance(context.Background(), "sbi-test", &si.UpdateSandboxInstanceRequest{Name: tc.value, Description: si.NewOptString("description-kept")})
			if err != nil {
				t.Fatal(err)
			}
			if !called || out.ID != "sbi-test" {
				t.Fatal("missing request or changed instance identity")
			}
		})
	}
}
