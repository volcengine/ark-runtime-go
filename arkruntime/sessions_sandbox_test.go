// Copyright (c) 2026 ByteDance Ltd. and/or its affiliates.
// SPDX-License-Identifier: Apache-2.0

package arkruntime

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"reflect"
	"testing"

	"github.com/volcengine/ark-runtime-go/arkruntime/model/session"
)

const selectedSandboxID = "sbi-selected"

func sandboxSessionFixture() *session.Session {
	const created = "2000-01-01T00:00:00Z"
	return &session.Session{
		ID:        testSessionID,
		Type:      session.SessionTypeSession,
		Status:    session.SessionStatusIdle,
		CreatedAt: created,
		UpdatedAt: created,
		Sandbox:   session.NewOptSandboxBinding(session.SandboxBinding{SandboxID: selectedSandboxID}),
	}
}

func TestCreateSessionSandboxWire(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodPost || r.URL.Path != sessionsPrefix {
			t.Errorf("unexpected request: %s %s", r.Method, r.URL.Path)
		}
		var body map[string]interface{}
		if err := json.NewDecoder(r.Body).Decode(&body); err != nil {
			t.Error(err)
		}
		want := map[string]interface{}{"sandbox": map[string]interface{}{"sandbox_id": selectedSandboxID}}
		if !reflect.DeepEqual(body, want) {
			t.Errorf("sandbox request = %#v, want %#v", body, want)
		}
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(sandboxSessionFixture())
	}))
	defer server.Close()
	client := NewClientWithApiKey("test", WithBaseUrl(server.URL))
	out, err := client.CreateSession(context.Background(), &session.CreateSessionRequest{Sandbox: session.NewOptSandboxBinding(session.SandboxBinding{SandboxID: selectedSandboxID})})
	if err != nil {
		t.Fatal(err)
	}
	if !out.Sandbox.Set || out.Sandbox.Value.SandboxID != selectedSandboxID || out.EnvironmentID.Set {
		t.Fatalf("unexpected binding: %+v", out)
	}
}

func TestListSessionsSandboxQueryWire(t *testing.T) {
	for _, withFilter := range []bool{false, true} {
		server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if r.Method != http.MethodGet || r.URL.Path != sessionsPrefix {
				t.Errorf("unexpected request: %s %s", r.Method, r.URL.Path)
			}
			q := r.URL.Query()
			if withFilter {
				if q.Get("sandbox.sandbox_id") != selectedSandboxID || len(q) != 1 {
					t.Errorf("unexpected sandbox filter: %v", q)
				}
			} else if len(q) != 0 {
				t.Errorf("omitted filter encoded: %v", q)
			}
			w.Header().Set("Content-Type", "application/json")
			_ = json.NewEncoder(w).Encode(map[string]interface{}{"data": []interface{}{sandboxSessionFixture()}})
		}))
		client := NewClientWithApiKey("test", WithBaseUrl(server.URL))
		var params *session.SessionsListParams
		if withFilter {
			params = &session.SessionsListParams{SandboxSandboxID: session.NewOptString(selectedSandboxID)}
		}
		out, err := client.ListSessions(context.Background(), params)
		server.Close()
		if err != nil {
			t.Fatal(err)
		}
		if len(out.Data) != 1 || !out.Data[0].Sandbox.Set || out.Data[0].Sandbox.Value.SandboxID != selectedSandboxID {
			t.Fatalf("lost response binding: %+v", out)
		}
	}
}

func TestSessionQueriesKeepSandboxAndEnvironment(t *testing.T) {
	for _, source := range []struct{ id, tag string }{
		{"env-source", "environment"},
		{"env_preset_code-runner", "template"},
		{"env-legacy", ""},
	} {
		sourceEnvironmentID := source.id
		fixture := sandboxSessionFixture()
		fixture.EnvironmentID = session.NewOptString(sourceEnvironmentID)
		idJSON, _ := json.Marshal(sourceEnvironmentID)
		environment := session.SessionEnvironment{"id": idJSON, "type": []byte(`"environment"`)}
		if source.tag != "" {
			tagJSON, _ := json.Marshal(source.tag)
			environment["tag"] = tagJSON
		}
		fixture.Environment = session.NewOptNilSessionEnvironment(environment)
		server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if r.Method != http.MethodGet {
				t.Errorf("unexpected method: %s", r.Method)
			}
			w.Header().Set("Content-Type", "application/json")
			if r.URL.Path == sessionsPrefix {
				_ = json.NewEncoder(w).Encode(map[string]interface{}{"data": []interface{}{fixture}})
			} else if r.URL.Path == sessionsPrefix+"/"+testSessionID {
				_ = json.NewEncoder(w).Encode(fixture)
			} else {
				t.Errorf("unexpected path: %s", r.URL.Path)
			}
		}))
		defer server.Close()
		client := NewClientWithApiKey("test", WithBaseUrl(server.URL))
		detail, err := client.GetSession(context.Background(), testSessionID)
		if err != nil {
			t.Fatal(err)
		}
		list, err := client.ListSessions(context.Background(), nil)
		if err != nil {
			t.Fatal(err)
		}
		if len(list.Data) != 1 {
			t.Fatalf("unexpected list size: %d", len(list.Data))
		}
		for _, value := range []*session.Session{detail, &list.Data[0]} {
			if !value.Sandbox.Set || value.Sandbox.Value.SandboxID != selectedSandboxID || !value.EnvironmentID.Set || value.EnvironmentID.Value != sourceEnvironmentID {
				t.Fatalf("query lost sandbox or environment: %+v", value)
			}
			if !value.Environment.Set || value.Environment.Null {
				t.Fatal("query lost environment snapshot")
			}
			if !reflect.DeepEqual(value.Environment.Value, environment) {
				t.Fatalf("query changed environment source tag: got %s, want %s", value.Environment.Value["tag"], environment["tag"])
			}
		}
	}
}
