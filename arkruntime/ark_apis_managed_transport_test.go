// Copyright (c) 2026 ByteDance Ltd. and/or its affiliates.
// SPDX-License-Identifier: Apache-2.0

package arkruntime

import (
	"context"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"

	bt "github.com/volcengine/ark-runtime-go/arkruntime/model/basetemplate"
	"github.com/volcengine/ark-runtime-go/arkruntime/model/environment"
	si "github.com/volcengine/ark-runtime-go/arkruntime/model/sandboxinstance"
	sm "github.com/volcengine/ark-runtime-go/arkruntime/model/sandboxmetric"
	ss "github.com/volcengine/ark-runtime-go/arkruntime/model/sandboxsnapshot"
	"github.com/volcengine/ark-runtime-go/arkruntime/model/session"
)

const arkApisSandboxContractID = "sbi-test"
const arkApisSandboxContractTTL int64 = 604800

const arkApisSandboxWireResponse = `{"id":"sbi-test","type":"sandbox_instance","name":"test","environment_id":"env-test","config_snapshot":{"type":"cloud","mounts":[]},"ttl_seconds":600,"status":"ready","runtime_status":"running","created_at":"2026-11-10T00:00:00Z","updated_at":"2026-11-10T00:00:00Z","expires_at":"2026-11-10T00:10:00Z","max_expires_at":"2026-11-10T23:30:00Z"}`
const arkApisSnapshotWireResponse = `{"id":"sbs-test","type":"sandbox_snapshot","name":"test","sandbox_instance_id":"sbi-test","config_snapshot":{"type":"cloud","mounts":[]},"status":"ready","created_at":"2026-11-10T00:00:00Z","updated_at":"2026-11-10T00:00:00Z","expires_at":"2027-05-09T00:00:00Z"}`

const arkApisSandboxTestBearer = "Bearer test-key"

func TestArkApisIndependentSandboxSDKWireContract(t *testing.T) {
	ctx := context.Background()
	for _, tc := range []struct {
		name, method, path, query, key, response string
		call                                     func(*Client) error
	}{
		{"create", "POST", "/sandbox_instances", "", "create", arkApisSandboxWireResponse, func(c *Client) error {
			_, e := c.CreateSandboxInstance(ctx, &si.CreateSandboxInstanceRequest{Name: "test", EnvironmentID: si.NewOptString("env-test"), TTLSeconds: si.NewOptInt64(arkApisSandboxContractTTL)}, &si.SandboxInstancesCreateParams{IdempotencyKey: "create"})
			return e
		}},
		{"get", "GET", "/sandbox_instances/sbi-test", "", "", arkApisSandboxWireResponse, func(c *Client) error { _, e := c.GetSandboxInstance(ctx, arkApisSandboxContractID); return e }},
		{"list", "GET", "/sandbox_instances", "limit=10", "", `{"data":[],"next_page":""}`, func(c *Client) error {
			_, e := c.ListSandboxInstances(ctx, &si.SandboxInstancesListParams{Limit: si.NewOptInt64(10)})
			return e
		}},
		{"update", "POST", "/sandbox_instances/sbi-test", "", "", arkApisSandboxWireResponse, func(c *Client) error {
			_, e := c.UpdateSandboxInstance(ctx, arkApisSandboxContractID, &si.UpdateSandboxInstanceRequest{Description: si.NewOptString("updated"), TTLSeconds: si.NewOptInt64(arkApisSandboxContractTTL)})
			return e
		}},
		{"pause", "POST", "/sandbox_instances/sbi-test/pause", "", "pause", arkApisSandboxWireResponse, func(c *Client) error {
			_, e := c.PauseSandboxInstance(ctx, nil, &si.SandboxInstancesPauseParams{ID: arkApisSandboxContractID, IdempotencyKey: "pause"})
			return e
		}},
		{"resume", "POST", "/sandbox_instances/sbi-test/resume", "", "resume", arkApisSandboxWireResponse, func(c *Client) error {
			_, e := c.ResumeSandboxInstance(ctx, &si.ResumeSandboxInstanceRequest{TTLSeconds: si.NewOptInt64(arkApisSandboxContractTTL)}, &si.SandboxInstancesResumeParams{ID: arkApisSandboxContractID, IdempotencyKey: "resume"})
			return e
		}},
		{"events", "GET", "/sandbox_instances/sbi-test/events", "limit=2&page=next", "", `{"data":[{"id":"evt-test","time":"2026-11-10T00:00:00Z","event":"沙箱创建成功"}],"next_page":"next"}`, func(c *Client) error {
			_, e := c.ListSandboxInstanceEvents(ctx, &si.SandboxInstancesEventsParams{ID: arkApisSandboxContractID, Limit: si.NewOptInt64(2), Page: si.NewOptString("next")})
			return e
		}},
		{"terminal", "POST", "/sandbox_instances/sbi-test/terminal", "", "", `{"url":"wss://example.com/terminal?token=test"}`, func(c *Client) error {
			_, e := c.CreateSandboxInstanceTerminal(ctx, arkApisSandboxContractID)
			return e
		}},
		{"delete", "DELETE", "/sandbox_instances/sbi-test", "force=true", "", arkApisSandboxWireResponse, func(c *Client) error {
			_, e := c.DeleteSandboxInstance(ctx, &si.SandboxInstancesRemoveParams{ID: arkApisSandboxContractID, Force: si.NewOptBool(true)})
			return e
		}},
		{"snapshot-create", "POST", "/sandbox_snapshots", "", "snapshot", arkApisSnapshotWireResponse, func(c *Client) error {
			_, e := c.CreateSandboxSnapshot(ctx, &ss.CreateSandboxSnapshotRequest{Name: "test", SandboxInstanceID: ss.NewOptString(arkApisSandboxContractID)}, &ss.SandboxSnapshotsCreateParams{IdempotencyKey: "snapshot"})
			return e
		}},
		{"snapshot-get", "GET", "/sandbox_snapshots/sbs-test", "", "", arkApisSnapshotWireResponse, func(c *Client) error { _, e := c.GetSandboxSnapshot(ctx, "sbs-test"); return e }},
		{"snapshot-list", "GET", "/sandbox_snapshots", "sandbox_instance_id=sbi-test", "", `{"data":[],"next_page":""}`, func(c *Client) error {
			_, e := c.ListSandboxSnapshots(ctx, &ss.SandboxSnapshotsListParams{SandboxInstanceID: ss.NewOptString(arkApisSandboxContractID)})
			return e
		}},
		{"snapshot-restore", "POST", "/sandbox_snapshots/sbs-test/restore", "", "restore", arkApisSandboxWireResponse, func(c *Client) error {
			_, e := c.RestoreSandboxSnapshot(ctx, &ss.RestoreSandboxSnapshotRequest{Name: "restored", TTLSeconds: ss.NewOptInt64(arkApisSandboxContractTTL)}, &ss.SandboxSnapshotsRestoreParams{ID: "sbs-test", IdempotencyKey: "restore"})
			return e
		}},
		{"snapshot-delete", "DELETE", "/sandbox_snapshots/sbs-test", "", "", arkApisSnapshotWireResponse, func(c *Client) error { _, e := c.DeleteSandboxSnapshot(ctx, "sbs-test"); return e }},
	} {
		t.Run(tc.name, func(t *testing.T) {
			called := false
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				called = true
				if r.Method != tc.method || r.URL.Path != tc.path || r.URL.RawQuery != tc.query {
					t.Errorf("request %s %s; want %s %s?%s", r.Method, r.URL, tc.method, tc.path, tc.query)
				}
				if r.Header.Get("Authorization") != arkApisSandboxTestBearer || r.Header.Get("Idempotency-Key") != tc.key {
					t.Error("missing authentication or wrong idempotency header")
				}
				body, _ := io.ReadAll(r.Body)
				switch tc.name {
				case "create", "update", "resume", "snapshot-restore":
					var policy struct {
						TTLSeconds int64 `json:"ttl_seconds"`
					}
					if err := json.Unmarshal(body, &policy); err != nil || policy.TTLSeconds != arkApisSandboxContractTTL {
						t.Errorf("idle policy missing or truncated in %s: %s", tc.name, body)
					}
				}
				if strings.Contains(string(body), `"session_id"`) {
					t.Error("independent API sent a Session dependency")
				}
				if (tc.method == "GET" || tc.method == "DELETE" || tc.name == "terminal") && len(body) != 0 {
					t.Errorf("unexpected request body: %s", body)
				}
				w.Header().Set("Content-Type", "application/json")
				io.WriteString(w, tc.response)
			}))
			defer server.Close()
			client := NewClientWithApiKey("test-key", WithBaseUrl(server.URL))
			if err := tc.call(client); err != nil {
				t.Fatal(err)
			}
			if !called {
				t.Fatal("request was not sent")
			}
		})
	}
}

const arkApisBaseTemplateFixture = `{"template_id":"preset","version":"1.10","name":"code","description":"","config":{"type":"cloud","template_id":"base","spec":"1x"},"created_at":"2026-11-11T00:00:00Z","preset":true}`
const arkApisBaseTemplateTestVersion = "1.10"

func TestArkApisBaseTemplatesHTTPContract(t *testing.T) {
	for _, tc := range []struct {
		path, query, response string
		call                  func(*Client) error
	}{
		{"/base_templates", "limit=2&page=p", `{"data":[],"next_page":""}`, func(c *Client) error {
			_, e := c.ListBaseTemplates(context.Background(), &bt.BaseTemplatesListParams{Limit: bt.NewOptInt64(2), Page: bt.NewOptString("p")})
			return e
		}},
		{"/base_templates/preset", "", arkApisBaseTemplateFixture, func(c *Client) error { _, e := c.GetBaseTemplate(context.Background(), "preset"); return e }},
		{"/base_templates/preset/versions", "limit=1", `{"data":[` + arkApisBaseTemplateFixture + `],"next_page":"next"}`, func(c *Client) error {
			_, e := c.ListBaseTemplateVersions(context.Background(), &bt.BaseTemplatesVersionsParams{TemplateID: "preset", Limit: bt.NewOptInt64(1)})
			return e
		}},
		{"/base_templates/preset/versions/1.10", "", arkApisBaseTemplateFixture, func(c *Client) error {
			out, e := c.GetBaseTemplateVersion(context.Background(), "preset", arkApisBaseTemplateTestVersion)
			if e == nil && out.Version != arkApisBaseTemplateTestVersion {
				t.Fatalf("version label changed: %q", out.Version)
			}
			return e
		}},
	} {
		t.Run(tc.path, func(t *testing.T) {
			srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if r.Method != http.MethodGet || r.URL.Path != tc.path || r.URL.RawQuery != tc.query {
					t.Errorf("unexpected request: %s %s", r.Method, r.URL)
				}
				b, _ := io.ReadAll(r.Body)
				if len(b) != 0 {
					t.Errorf("GET body: %s", b)
				}
				w.Header().Set("Content-Type", "application/json")
				_, _ = io.WriteString(w, tc.response)
			}))
			defer srv.Close()
			c := NewClientWithApiKey("test", WithBaseUrl(srv.URL), WithRetryTimes(0))
			if err := tc.call(c); err != nil {
				t.Fatal(err)
			}
		})
	}
}

const arkApisEnvironmentBuildWire = `{"id":"build-1","environment_id":"env/a b","status":"failed","config_hash":"hash","created_at":"2026-11-16T00:00:00Z","completed_at":"2026-11-16T00:01:00Z","error_code":"SNAPSHOT_BUILD_FAILED","error_message":"package yq was not found"}`

const arkApisReadyBuildWire = `{"id":"build-2","environment_id":"env/a b","status":"succeeded","config_hash":"hash","created_at":"2026-11-16T00:00:00Z","expires_at":"2026-11-21T00:01:00Z"}`

func TestArkApisEnvironmentBuildHTTPContract(t *testing.T) {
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
			_, _ = io.WriteString(w, arkApisEnvironmentBuildWire)
			return
		}
		if r.Method != http.MethodGet || r.URL.Query().Get("before") != "9" || r.URL.Query().Get("limit") != "1" {
			t.Errorf("unexpected list request: %s %s", r.Method, r.URL.RawQuery)
		}
		_, _ = io.WriteString(w, `{"items":[`+arkApisReadyBuildWire+`],"next_cursor":"8"}`)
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

const arkApisMetricQuerySingle = "single"

const arkApisMetricFixture = `{"timestamp":"2038-01-19T03:14:08Z","timestamp_unix":2147483648,"cpu_count":2,"cpu_used_pct":0,"mem_used":0,"mem_total":4294967296,"mem_cache":0,"disk_used":1,"disk_total":10737418240}`

func TestArkApisSandboxMetricsWireContract(t *testing.T) {
	for _, kind := range []string{"list", arkApisMetricQuerySingle, "empty"} {
		t.Run(kind, func(t *testing.T) {
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if r.Method != http.MethodGet || r.Header.Get("Authorization") != arkApisSandboxTestBearer || r.Header.Get("X-API-Key") != "" {
					t.Error("wrong method or authentication")
				}
				body, err := io.ReadAll(r.Body)
				if err != nil || len(body) != 0 {
					t.Error("GET must not send body")
				}
				w.Header().Set("Content-Type", "application/json")
				if kind == "list" {
					if r.URL.Path != "/api/v3/sandbox_instances/metrics" || strings.Join(r.URL.Query()["ids"], ",") != "sbi-one,sbi-two" {
						t.Errorf("unexpected route %s", r.URL)
					}
					_, _ = w.Write([]byte(`{"data":{"sbi-one":` + arkApisMetricFixture + `}}`))
				} else {
					if r.URL.EscapedPath() != "/api/v3/sandbox_instances/owned%2Fvalue/metrics" {
						t.Errorf("bad path escaping %s", r.URL.EscapedPath())
					}
					if kind == arkApisMetricQuerySingle && (r.URL.Query().Get("start") != "0" || r.URL.Query().Get("end") != "2147483648") {
						t.Errorf("times not preserved %s", r.URL)
					}
					if kind == "empty" && r.URL.RawQuery != "" {
						t.Error("omitted times must not become zero")
					}
					data := "[]"
					if kind == arkApisMetricQuerySingle {
						data = "[" + arkApisMetricFixture + "]"
					}
					_, _ = w.Write([]byte(`{"data":` + data + `}`))
				}
			}))
			defer server.Close()
			client := NewClientWithApiKey("test-key", WithBaseUrl(server.URL+"/api/v3"), WithRetryTimes(0))
			if kind == "list" {
				out, err := client.ListSandboxMetrics(context.Background(), &sm.SandboxMetricsListParams{Ids: []string{"sbi-one", "sbi-two"}})
				if err != nil {
					t.Fatal(err)
				}
				if len(out.Data) != 1 || out.Data["sbi-one"].MemTotal != 4294967296 {
					t.Fatalf("unexpected metrics %#v", out)
				}
			} else {
				params := &sm.SandboxMetricsRetrieveParams{ID: "owned/value"}
				if kind == arkApisMetricQuerySingle {
					params.Start = sm.NewOptInt64(0)
					params.End = sm.NewOptInt64(2147483648)
				}
				out, err := client.GetSandboxMetrics(context.Background(), params)
				if err != nil {
					t.Fatal(err)
				}
				if kind == "empty" {
					if out == nil || len(out) != 0 {
						t.Fatal("empty JSON array lost")
					}
					return
				}
				if len(out) != 1 || out[0].TimestampUnix != 2147483648 {
					t.Fatalf("unexpected sample %#v", out)
				}
				data, err := json.Marshal(out[0])
				if err != nil {
					t.Fatal(err)
				}
				var fields map[string]any
				if err := json.Unmarshal(data, &fields); err != nil {
					t.Fatal(err)
				}
				if len(fields) != 9 {
					t.Fatalf("required zero fields omitted: %s", data)
				}
			}
		})
	}
}

func TestArkApisForkSessionHTTP(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var body map[string]any
		if err := json.NewDecoder(r.Body).Decode(&body); err != nil || r.Method != http.MethodPost || r.URL.EscapedPath() != "/sessions/s%2F1/fork" || body["title"] != "fork" {
			t.Errorf("unexpected fork request: %s %s body=%v err=%v", r.Method, r.URL, body, err)
		}
		writeSessionTestResponse(t, w, "child", "idle")
	}))
	defer server.Close()
	client := NewClientWithApiKey(t.Name(), WithBaseUrl(server.URL))
	got, err := client.ForkSession(context.Background(), "s/1", &session.ForkSessionRequest{Title: session.NewOptString("fork")})
	if err != nil || got == nil || got.ID != "child" {
		t.Fatalf("fork response: %+v, err=%v", got, err)
	}
}
