// Copyright (c) 2026 ByteDance Ltd. and/or its affiliates.
// SPDX-License-Identifier: Apache-2.0

package arkruntime

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	si "github.com/volcengine/ark-runtime-go/arkruntime/model/sandboxinstance"
	ss "github.com/volcengine/ark-runtime-go/arkruntime/model/sandboxsnapshot"
	"github.com/volcengine/ark-runtime-go/arkruntime/model/session"
)

const sandboxContractID = "sbi-test"
const sandboxContractTTL int64 = 604800

const sandboxWireResponse = `{"id":"sbi-test","type":"sandbox_instance","name":"test","environment_id":"env-test","config_snapshot":{"type":"cloud","mounts":[]},"ttl_seconds":600,"status":"ready","runtime_status":"running","created_at":"2026-11-10T00:00:00Z","updated_at":"2026-11-10T00:00:00Z","expires_at":"2026-11-10T00:10:00Z","max_expires_at":"2026-11-10T23:30:00Z"}`
const snapshotWireResponse = `{"id":"sbs-test","type":"sandbox_snapshot","name":"test","sandbox_instance_id":"sbi-test","config_snapshot":{"type":"cloud","mounts":[]},"status":"ready","created_at":"2026-11-10T00:00:00Z","updated_at":"2026-11-10T00:00:00Z","expires_at":"2027-05-09T00:00:00Z"}`

const sandboxTestBearer = "Bearer test-key"

func TestIndependentSandboxSDKWireContract(t *testing.T) {
	ctx := context.Background()
	for _, tc := range []struct {
		name, method, path, query, key, response string
		call                                     func(*Client) error
	}{
		{"create", "POST", "/sandbox_instances", "", "create", sandboxWireResponse, func(c *Client) error {
			_, e := c.CreateSandboxInstance(ctx, &si.CreateSandboxInstanceRequest{Name: "test", EnvironmentID: si.NewOptString("env-test"), TTLSeconds: si.NewOptInt64(sandboxContractTTL)}, &si.SandboxInstancesCreateParams{IdempotencyKey: "create"})
			return e
		}},
		{"get", "GET", "/sandbox_instances/sbi-test", "", "", sandboxWireResponse, func(c *Client) error { _, e := c.GetSandboxInstance(ctx, sandboxContractID); return e }},
		{"list", "GET", "/sandbox_instances", "limit=10", "", `{"data":[],"next_page":""}`, func(c *Client) error {
			_, e := c.ListSandboxInstances(ctx, &si.SandboxInstancesListParams{Limit: si.NewOptInt64(10)})
			return e
		}},
		{"update", "POST", "/sandbox_instances/sbi-test", "", "", sandboxWireResponse, func(c *Client) error {
			_, e := c.UpdateSandboxInstance(ctx, sandboxContractID, &si.UpdateSandboxInstanceRequest{Description: si.NewOptString("updated"), TTLSeconds: si.NewOptInt64(sandboxContractTTL)})
			return e
		}},
		{"pause", "POST", "/sandbox_instances/sbi-test/pause", "", "pause", sandboxWireResponse, func(c *Client) error {
			_, e := c.PauseSandboxInstance(ctx, nil, &si.SandboxInstancesPauseParams{ID: sandboxContractID, IdempotencyKey: "pause"})
			return e
		}},
		{"resume", "POST", "/sandbox_instances/sbi-test/resume", "", "resume", sandboxWireResponse, func(c *Client) error {
			_, e := c.ResumeSandboxInstance(ctx, &si.ResumeSandboxInstanceRequest{TTLSeconds: si.NewOptInt64(sandboxContractTTL)}, &si.SandboxInstancesResumeParams{ID: sandboxContractID, IdempotencyKey: "resume"})
			return e
		}},
		{"events", "GET", "/sandbox_instances/sbi-test/events", "limit=2&page=next", "", `{"data":[{"id":"evt-test","time":"2026-11-10T00:00:00Z","event":"沙箱创建成功"}],"next_page":"next"}`, func(c *Client) error {
			_, e := c.ListSandboxInstanceEvents(ctx, &si.SandboxInstancesEventsParams{ID: sandboxContractID, Limit: si.NewOptInt64(2), Page: si.NewOptString("next")})
			return e
		}},
		{"terminal", "POST", "/sandbox_instances/sbi-test/terminal", "", "", `{"url":"wss://example.com/terminal?token=test"}`, func(c *Client) error { _, e := c.CreateSandboxInstanceTerminal(ctx, sandboxContractID); return e }},
		{"delete", "DELETE", "/sandbox_instances/sbi-test", "force=true", "", sandboxWireResponse, func(c *Client) error {
			_, e := c.DeleteSandboxInstance(ctx, &si.SandboxInstancesRemoveParams{ID: sandboxContractID, Force: si.NewOptBool(true)})
			return e
		}},
		{"snapshot-create", "POST", "/sandbox_snapshots", "", "snapshot", snapshotWireResponse, func(c *Client) error {
			_, e := c.CreateSandboxSnapshot(ctx, &ss.CreateSandboxSnapshotRequest{Name: "test", SandboxInstanceID: ss.NewOptString(sandboxContractID)}, &ss.SandboxSnapshotsCreateParams{IdempotencyKey: "snapshot"})
			return e
		}},
		{"snapshot-get", "GET", "/sandbox_snapshots/sbs-test", "", "", snapshotWireResponse, func(c *Client) error { _, e := c.GetSandboxSnapshot(ctx, "sbs-test"); return e }},
		{"snapshot-list", "GET", "/sandbox_snapshots", "sandbox_instance_id=sbi-test", "", `{"data":[],"next_page":""}`, func(c *Client) error {
			_, e := c.ListSandboxSnapshots(ctx, &ss.SandboxSnapshotsListParams{SandboxInstanceID: ss.NewOptString(sandboxContractID)})
			return e
		}},
		{"snapshot-restore", "POST", "/sandbox_snapshots/sbs-test/restore", "", "restore", sandboxWireResponse, func(c *Client) error {
			_, e := c.RestoreSandboxSnapshot(ctx, &ss.RestoreSandboxSnapshotRequest{Name: "restored", TTLSeconds: ss.NewOptInt64(sandboxContractTTL)}, &ss.SandboxSnapshotsRestoreParams{ID: "sbs-test", IdempotencyKey: "restore"})
			return e
		}},
		{"snapshot-delete", "DELETE", "/sandbox_snapshots/sbs-test", "", "", snapshotWireResponse, func(c *Client) error { _, e := c.DeleteSandboxSnapshot(ctx, "sbs-test"); return e }},
	} {
		t.Run(tc.name, func(t *testing.T) {
			called := false
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				called = true
				if r.Method != tc.method || r.URL.Path != tc.path || r.URL.RawQuery != tc.query {
					t.Errorf("request %s %s; want %s %s?%s", r.Method, r.URL, tc.method, tc.path, tc.query)
				}
				if r.Header.Get("Authorization") != sandboxTestBearer || r.Header.Get("Idempotency-Key") != tc.key {
					t.Error("missing authentication or wrong idempotency header")
				}
				body, _ := io.ReadAll(r.Body)
				switch tc.name {
				case "create", "update", "resume", "snapshot-restore":
					var policy struct {
						TTLSeconds int64 `json:"ttl_seconds"`
					}
					if err := json.Unmarshal(body, &policy); err != nil || policy.TTLSeconds != sandboxContractTTL {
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

func TestSessionSandboxWireContract(t *testing.T) {
	binding := session.NewOptSandboxBinding(session.SandboxBinding{SandboxID: sandboxContractID})
	ctx := context.Background()
	for _, action := range []string{"create", "get", "update", "upgrade", "archive"} {
		t.Run(action, func(t *testing.T) {
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if action == "get" {
					if r.Method != "GET" || r.URL.Query().Get("sandbox.sandbox_id") != sandboxContractID {
						t.Errorf("query: %s", r.URL)
					}
				} else {
					var body map[string]json.RawMessage
					if err := json.NewDecoder(r.Body).Decode(&body); err != nil {
						t.Error(err)
					}
					if string(body["sandbox"]) != `{"sandbox_id":"sbi-test"}` {
						t.Errorf("binding: %s", body["sandbox"])
					}
					for _, key := range []string{"environment", "environment_id", "resources", "sandbox_instance_id"} {
						if _, ok := body[key]; ok {
							t.Errorf("unexpected %s", key)
						}
					}
				}
				w.Header().Set("Content-Type", "application/json")
				io.WriteString(w, `{
                    "id": "ses-test",
                    "type": "session",
                    "status": "idle",
                    "sandbox": {"sandbox_id": "sbi-test"},
                    "stats": {"active_seconds": 1.5, "duration_seconds": 4},
                    "usage": {"input_tokens": 5, "output_tokens": 2, "cache_read_input_tokens": 0,
                              "active_seconds": 1.5, "server_tool_use": {"video_generate": [
                                {"name":"video","id":"model-1","requests":2,"tokens":23}]}},
                    "agent": {},
                    "created_at": "2026-11-10T00:00:00Z",
                    "updated_at": "2026-11-10T00:00:00Z"
                }`)
			}))
			defer server.Close()
			c := NewClientWithApiKey("test", WithBaseUrl(server.URL))
			var out *session.Session
			var err error
			switch action {
			case "create":
				out, err = c.CreateSession(ctx, &session.CreateSessionRequest{Sandbox: binding})
			case "get":
				out, err = c.GetSession(ctx, "ses-test", WithQuery("sandbox.sandbox_id", sandboxContractID))
			case "update":
				out, err = c.UpdateSession(ctx, "ses-test", &session.UpdateSessionRequest{Sandbox: binding, Title: session.NewOptString("updated")})
			case "upgrade":
				out, err = c.UpgradeSession(ctx, "ses-test", &session.CreateSessionUpgradeRequest{Sandbox: binding, VaultIds: []string{}})
			case "archive":
				out, err = c.ArchiveSessionWithRequest(ctx, "ses-test", &session.ArchiveSessionRequest{Sandbox: binding})
			}
			if err != nil {
				t.Fatal(err)
			}
			usage := out.Usage.Value
			video := usage.ServerToolUse.Value.VideoGenerate
			if !out.Stats.Set || out.Stats.Value.DurationSeconds != 4 || usage.ActiveSeconds.Value != 1.5 ||
				len(video) != 1 || video[0] != (session.VideoGenerateUsage{Name: "video", ID: "model-1", Requests: 2, Tokens: 23}) {
				t.Fatalf("session stats or usage lost: %+v, %+v", out.Stats, usage)
			}
			if !out.Sandbox.Set || out.Sandbox.Value.SandboxID != sandboxContractID || out.EnvironmentID.Set {
				t.Fatalf("binding response: %+v", out)
			}
		})
	}
}

func TestRestoreTemplateSandboxPreservesSource(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodPost || r.URL.Path != "/sandbox_snapshots/sbs-test/restore" {
			t.Errorf("unexpected request: %s %s", r.Method, r.URL.Path)
		}
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusAccepted)
		io.WriteString(w, strings.Replace(sandboxWireResponse, `"environment_id":"env-test"`, `"environment_id":"","template_id":"env_preset_code-runner","template_version":"1.10"`, 1))
	}))
	defer server.Close()
	client := NewClientWithApiKey("test-key", WithBaseUrl(server.URL))
	restored, err := client.RestoreSandboxSnapshot(context.Background(), &ss.RestoreSandboxSnapshotRequest{Name: "restored"}, &ss.SandboxSnapshotsRestoreParams{ID: "sbs-test", IdempotencyKey: "restore-template"})
	if err != nil {
		t.Fatal(err)
	}
	if restored.EnvironmentID != "" || !restored.TemplateID.Set || restored.TemplateID.Value != "env_preset_code-runner" || !restored.TemplateVersion.Set || restored.TemplateVersion.Value != "1.10" {
		t.Fatalf("template source lost on restore: %+v", restored)
	}
}

func TestSandboxMountWireCompatibility(t *testing.T) {
	const withoutID = `{"type":"tos","bucket":"bucket-demo","prefix":"","region":"cn-beijing","mount_path":"/data/","access":"read_only"}`
	var mount si.MountSpec
	if err := json.Unmarshal([]byte(withoutID), &mount); err != nil {
		t.Fatal(err)
	}
	if mount.MountID != "" || mount.Type.Value != si.MountSpecTypeTos {
		t.Fatalf("decoded mount: %+v", mount)
	}
	for _, id := range []string{"", "existing-id"} {
		mount.MountID = id
		data, err := json.Marshal(&mount)
		if err != nil {
			t.Fatal(err)
		}
		var fields map[string]string
		if err := json.Unmarshal(data, &fields); err != nil {
			t.Fatal(err)
		}
		got, present := fields["mount_id"]
		prefix, hasPrefix := fields["prefix"]
		if got != id || present != (id != "") || !hasPrefix || prefix != "" || fields["mount_path"] != "/data/" {
			t.Fatalf("encoded mount for %q: %s", id, data)
		}
	}
	if err := json.Unmarshal([]byte(strings.Replace(withoutID, `"prefix":"",`, "", 1)), &mount); err == nil {
		t.Fatal("missing required prefix was accepted")
	}

	var overrides si.SandboxConfigOverrides
	for i := 0; i < 5; i++ {
		mount.MountID = ""
		mount.MountPath = fmt.Sprintf("/data-%d", i)
		overrides.Mounts = append(overrides.Mounts, mount)
	}
	if err := overrides.Validate(); err != nil {
		t.Fatalf("five mounts with a shared bucket root: %v", err)
	}
	mount.MountPath = "/data-5"
	overrides.Mounts = append(overrides.Mounts, mount)
	if err := overrides.Validate(); err == nil {
		t.Fatal("six new mounts were accepted")
	}

	var frozen si.SandboxInstance
	legacy := strings.Repeat(withoutID+",", 9) + withoutID
	if err := json.Unmarshal([]byte(strings.Replace(sandboxWireResponse, `"mounts":[]`, `"mounts":[`+legacy+`]`, 1)), &frozen); err != nil {
		t.Fatal(err)
	}
	if len(frozen.ConfigSnapshot.Mounts) != 10 {
		t.Fatalf("decoded %d legacy mounts", len(frozen.ConfigSnapshot.Mounts))
	}
}

func TestSandboxIdleTTLBounds(t *testing.T) {
	for _, tc := range []struct {
		seconds int64
		valid   bool
	}{{59, false}, {60, true}, {604800, true}, {604801, false}} {
		idle := si.NewOptInt64(tc.seconds)
		requests := map[string]interface{ Validate() error }{
			"create":  &si.CreateSandboxInstanceRequest{Name: "instance", EnvironmentID: si.NewOptString("env-test"), TTLSeconds: idle},
			"update":  &si.UpdateSandboxInstanceRequest{TTLSeconds: idle},
			"resume":  &si.ResumeSandboxInstanceRequest{TTLSeconds: idle},
			"restore": &ss.RestoreSandboxSnapshotRequest{Name: "restored", TTLSeconds: ss.NewOptInt64(tc.seconds)},
		}
		for action, request := range requests {
			if err := request.Validate(); (err == nil) != tc.valid {
				t.Errorf("%s ttl_seconds=%d: %v", action, tc.seconds, err)
			}
		}
	}
}
