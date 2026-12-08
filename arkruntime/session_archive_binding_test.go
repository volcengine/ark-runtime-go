// Copyright (c) 2026 ByteDance Ltd. and/or its affiliates.
// SPDX-License-Identifier: Apache-2.0

package arkruntime

import (
	"context"
	"io"
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/volcengine/ark-runtime-go/arkruntime/model/session"
)

func TestArkApisSessionArchiveBinding(t *testing.T) {
	for _, tc := range []struct {
		name    string
		request *session.ArchiveSessionRequest
		want    string
	}{
		{"omitted", nil, ""},
		{"empty object", &session.ArchiveSessionRequest{}, "{}"},
		{"assert binding", &session.ArchiveSessionRequest{
			Sandbox: session.NewOptSandboxBinding(session.SandboxBinding{SandboxID: "sbi-client"}),
		}, `{"sandbox":{"sandbox_id":"sbi-client"}}`},
	} {
		t.Run(tc.name, func(t *testing.T) {
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				body, err := io.ReadAll(r.Body)
				if err != nil || r.Method != http.MethodPost || r.URL.EscapedPath() != "/sessions/s%2F1/archive" || string(body) != tc.want {
					t.Errorf("unexpected request: %s %s body=%q err=%v", r.Method, r.URL, body, err)
				}
				writeSessionTestResponse(t, w, "s/1", "terminated")
			}))
			defer server.Close()
			client := NewClientWithApiKey(t.Name(), WithBaseUrl(server.URL))
			got, err := client.ArchiveSessionWithRequest(context.Background(), "s/1", tc.request)
			if err != nil || got == nil || got.ID != "s/1" {
				t.Fatalf("archive response: %+v, err=%v", got, err)
			}
		})
	}
}
