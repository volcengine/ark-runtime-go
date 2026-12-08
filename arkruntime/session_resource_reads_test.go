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

const testSessionResourceID = "resource-1"

func TestSessionResourceReads(t *testing.T) {
	const path = "/sessions/s%2F1/resources"
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodGet {
			t.Errorf("unexpected method %s", r.Method)
		}
		switch r.URL.EscapedPath() {
		case path:
			if r.URL.Query().Get("limit") != "2" || r.URL.Query().Get("after") != "a+b" {
				t.Errorf("unexpected pagination %s", r.URL.RawQuery)
			}
			io.WriteString(w, `{"data":[{"id":"resource-1","type":"file","file_id":"file-1"}]}`)
		case path + "/r%2F1":
			io.WriteString(w, `{"id":"resource-1","type":"file","file_id":"file-1"}`)
		default:
			t.Errorf("unexpected URL %v", r.URL)
			http.NotFound(w, r)
		}
	}))
	defer server.Close()
	c := NewClientWithApiKey("test", WithBaseUrl(server.URL), WithRetryTimes(0))
	page, err := c.ListSessionResourcesWithParams(context.Background(), &session.SessionResourcesListParams{
		SessionId: "s/1", Limit: session.NewOptInt32(2), After: session.NewOptString("a+b"),
	})
	if err != nil || len(page.Data) != 1 || page.Data[0].ID.Value != testSessionResourceID {
		t.Fatalf("unexpected page %v, %v", page, err)
	}
	resource, err := c.GetSessionResource(context.Background(), "s/1", "r/1")
	if err != nil || resource.ID.Value != testSessionResourceID {
		t.Fatalf("unexpected resource %v, %v", resource, err)
	}
}
