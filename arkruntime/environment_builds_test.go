// Copyright (c) 2026 ByteDance Ltd. and/or its affiliates.
// SPDX-License-Identifier: Apache-2.0

package arkruntime

import (
	"context"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"sync/atomic"
	"testing"

	"github.com/volcengine/ark-runtime-go/arkruntime/model/environment"
)

const environmentBuildWire = `{"id":"build-1","environment_id":"env/a b","status":"failed","config_hash":"hash","created_at":"2026-11-16T00:00:00Z","completed_at":"2026-11-16T00:01:00Z","error_code":"SNAPSHOT_BUILD_FAILED","error_message":"package yq was not found"}`

const readyBuildWire = `{"id":"build-2","environment_id":"env/a b","status":"succeeded","config_hash":"hash","created_at":"2026-11-16T00:00:00Z","expires_at":"2026-11-21T00:01:00Z"}`

func TestEnvironmentBuildHTTPContract(t *testing.T) {
	var calls atomic.Int32
	s := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		calls.Add(1)
		if r.URL.EscapedPath() != "/environments/env%2Fa%20b/builds" {
			t.Errorf("escaped path = %s", r.URL.EscapedPath())
		}
		if r.Header.Get("Authorization") != "Bearer test-key" {
			t.Error("authorization missing")
		}
		raw, err := io.ReadAll(r.Body)
		if err != nil || len(raw) != 0 {
			t.Errorf("expected bodyless request: %q, %v", raw, err)
		}
		w.Header().Set("Content-Type", "application/json")
		if r.Method == http.MethodPost {
			if r.Header.Get("Idempotency-Key") != "stable-key" {
				t.Error("idempotency key changed")
			}
			w.WriteHeader(http.StatusAccepted)
			_, _ = io.WriteString(w, environmentBuildWire)
			return
		}
		if r.Method != http.MethodGet || r.URL.Query().Get("before") != "9" || r.URL.Query().Get("limit") != "1" {
			t.Errorf("unexpected list request: %s %s", r.Method, r.URL.RawQuery)
		}
		_, _ = io.WriteString(w, `{"items":[`+readyBuildWire+`],"next_cursor":"8"}`)
	}))
	defer s.Close()
	c := NewClientWithApiKey("test-key", WithBaseUrl(s.URL))
	row, err := c.CreateEnvironmentBuild(context.Background(), &environment.EnvironmentBuildsCreateParams{EnvironmentId: "env/a b", IdempotencyKey: "stable-key"})
	if err != nil {
		t.Fatal(err)
	}
	if row.ExpiresAt.IsSet() || row.ID != "build-1" || row.Status != environment.EnvironmentBuildStatusFailed || row.ErrorCode.Value != "SNAPSHOT_BUILD_FAILED" || row.ErrorMessage.Value != "package yq was not found" {
		t.Fatalf("unexpected build: %+v", row)
	}
	out, err := c.ListEnvironmentBuilds(context.Background(), &environment.EnvironmentBuildsListParams{EnvironmentId: "env/a b", Before: environment.NewOptString("9"), Limit: environment.NewOptInt32(1)})
	if err != nil {
		t.Fatal(err)
	}
	if len(out.Items) != 1 || out.Items[0].ExpiresAt != environment.NewOptString("2026-11-21T00:01:00Z") || out.NextCursor.Value != "8" {
		t.Fatalf("unexpected list: %+v", out)
	}
	if calls.Load() != 2 {
		t.Fatal("unexpected request count")
	}
}

func TestEnvironmentBuildNoWriteRetryAndInvalidInput(t *testing.T) {
	var calls atomic.Int32
	s := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		calls.Add(1)
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusServiceUnavailable)
		_, _ = io.WriteString(w, `{"error":{"code":"ServiceUnavailable","message":"unavailable"}}`)
	}))
	defer s.Close()
	c := NewClientWithApiKey("test-key", WithBaseUrl(s.URL))
	_, err := c.CreateEnvironmentBuild(context.Background(), &environment.EnvironmentBuildsCreateParams{EnvironmentId: "env-1", IdempotencyKey: "key"})
	if err == nil || calls.Load() != 1 {
		t.Fatalf("write should fail once: calls=%d error=%v", calls.Load(), err)
	}
	for _, p := range []*environment.EnvironmentBuildsCreateParams{nil, {}, {EnvironmentId: "env-1", IdempotencyKey: " "}} {
		if _, err = c.CreateEnvironmentBuild(context.Background(), p); err == nil {
			t.Error("invalid create accepted")
		}
	}
	for _, p := range []*environment.EnvironmentBuildsListParams{nil, {}, {EnvironmentId: "env-1", Before: environment.NewOptString("0")}, {EnvironmentId: "env-1", Before: environment.NewOptString("18446744073709551616")}, {EnvironmentId: "env-1", Limit: environment.NewOptInt32(0)}, {EnvironmentId: "env-1", Limit: environment.NewOptInt32(101)}} {
		if _, err = c.ListEnvironmentBuilds(context.Background(), p); err == nil {
			t.Error("invalid list accepted")
		}
	}
	if calls.Load() != 1 {
		t.Fatal("invalid input reached server")
	}
}

func TestTemplateBuildUsesExistingEnvironmentBuildAPI(t *testing.T) {
	calls := 0
	const templateID = "browser"
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		calls++
		if r.URL.Path != "/environments/"+templateID+"/builds" {
			t.Errorf("unexpected route: %s", r.URL.Path)
		}
		w.Header().Set("Content-Type", "application/json")
		row := environment.EnvironmentBuild{ID: templateID, EnvironmentID: templateID, Status: environment.EnvironmentBuildStatusBuilding}
		if r.Method == http.MethodPost {
			if r.Header.Get("Idempotency-Key") != "template-build" {
				t.Error("idempotency key changed")
			}
			w.WriteHeader(http.StatusAccepted)
			if err := json.NewEncoder(w).Encode(&row); err != nil {
				t.Error(err)
			}
		} else {
			if err := json.NewEncoder(w).Encode(&environment.ListEnvironmentBuildsResponse{Items: []environment.EnvironmentBuild{row}}); err != nil {
				t.Error(err)
			}
		}
	}))
	defer srv.Close()
	cli := NewClientWithApiKey("test-key", WithBaseUrl(srv.URL))
	row, err := cli.CreateEnvironmentBuild(context.Background(), &environment.EnvironmentBuildsCreateParams{EnvironmentId: templateID, IdempotencyKey: "template-build"})
	if err != nil || row.EnvironmentID != templateID {
		t.Fatalf("create: %+v %v", row, err)
	}
	list, err := cli.ListEnvironmentBuilds(context.Background(), &environment.EnvironmentBuildsListParams{EnvironmentId: templateID})
	if err != nil || len(list.Items) != 1 || list.Items[0].EnvironmentID != templateID {
		t.Fatalf("list: %+v %v", list, err)
	}
	if calls != 2 {
		t.Fatalf("unexpected retries: %d", calls)
	}
}
