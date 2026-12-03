// Copyright (c) 2026 ByteDance Ltd. and/or its affiliates.
// SPDX-License-Identifier: Apache-2.0

package arkruntime

import (
	"context"
	"io"
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/volcengine/ark-runtime-go/arkruntime/model/sandboxinstance"
)

func TestSandboxInstanceDeleteResponses(t *testing.T) {
	const deletedInstanceID = "sbi-delete-fixture"
	const instance = `{"id":"` + deletedInstanceID + `","type":"sandbox_instance","name":"test","environment_id":"env-test","config_snapshot":{"type":"cloud","mounts":[]},"ttl_seconds":600,"status":"ready","runtime_status":"running","created_at":"2026-11-10T00:00:00Z","updated_at":"2026-11-10T00:00:00Z","expires_at":"2026-11-10T00:10:00Z","max_expires_at":"2026-11-10T23:30:00Z"}`
	for _, tc := range []struct {
		name      string
		status    int
		body      string
		wantError bool
	}{
		{"accepted", 202, instance, false},
		{"released", 204, "", false},
		{"legacy", 200, instance, false},
		{"missing body", 202, "", true},
		{"bad request", 400, `{"error":{"code":"InvalidParameter","message":"invalid"}}`, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			requests := 0
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				requests++
				if r.Method != http.MethodDelete || r.URL.EscapedPath() != "/sandbox_instances/a%2Fb" || r.URL.Query().Get("force") != "false" {
					t.Errorf("unexpected request %s %s", r.Method, r.URL)
				}
				w.Header().Set("Content-Type", "application/json")
				w.WriteHeader(tc.status)
				if tc.body != "" {
					io.WriteString(w, tc.body)
				}
			}))
			defer server.Close()
			retries := 0
			if tc.status == 204 {
				retries = 1
			}
			client := NewClientWithApiKey("test", WithBaseUrl(server.URL), WithRetryTimes(retries))
			result, err := client.DeleteSandboxInstance(context.Background(), &sandboxinstance.SandboxInstancesRemoveParams{
				ID: "a/b", Force: sandboxinstance.NewOptBool(false),
			})
			if (err != nil) != tc.wantError {
				t.Fatalf("unexpected error %v", err)
			}
			if tc.wantError || tc.status == 204 {
				if result != nil {
					t.Fatalf("expected nil result, got %+v", result)
				}
			} else if result == nil || result.ID != deletedInstanceID {
				t.Fatalf("unexpected instance %+v", result)
			}
			if requests != 1 {
				t.Fatalf("sent %d DELETE requests", requests)
			}
		})
	}
}
