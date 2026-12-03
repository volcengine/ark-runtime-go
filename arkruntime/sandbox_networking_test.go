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

func TestSandboxNetworkingUpdateNativeWire(t *testing.T) {
	for _, mode := range []string{"omitted", "limited", "unrestricted"} {
		t.Run(mode, func(t *testing.T) {
			body := &si.UpdateSandboxInstanceRequest{Description: si.NewOptString("keep-description")}
			if mode != "omitted" {
				body.Networking = si.NewOptArkEnvironmentNetworkingConfig(si.ArkEnvironmentNetworkingConfig{
					Type:                 si.ArkEnvironmentNetworkingType(mode),
					AllowMcpServers:      si.NewOptBool(false),
					AllowPackageManagers: si.NewOptBool(true),
					AllowedHosts:         []string{"example.com"},
				})
			}
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if r.Method != http.MethodPost || r.URL.Path != "/sandbox_instances/sbi-test" || r.Header.Get("Authorization") != sandboxTestBearer {
					t.Error("unexpected route or authentication")
				}
				var wire map[string]json.RawMessage
				if err := json.NewDecoder(r.Body).Decode(&wire); err != nil {
					t.Error(err)
				}
				value, exists := wire["networking"]
				if exists != (mode != "omitted") {
					t.Error("networking presence changed")
				}
				if exists {
					var policy map[string]json.RawMessage
					if err := json.Unmarshal(value, &policy); err != nil {
						t.Error(err)
					}
					var mcp, packages *bool
					if err := json.Unmarshal(policy["allow_mcp_servers"], &mcp); err != nil {
						t.Error(err)
					}
					if err := json.Unmarshal(policy["allow_package_managers"], &packages); err != nil {
						t.Error(err)
					}
					if string(policy["type"]) != `"`+mode+`"` || mcp == nil || *mcp || packages == nil || !*packages || string(policy["allowed_hosts"]) != `["example.com"]` {
						t.Errorf("networking fields changed: %s", value)
					}
				}
				if string(wire["description"]) != `"keep-description"` {
					t.Error("description lost")
				}
				w.Header().Set("Content-Type", "application/json")
				_, _ = io.WriteString(w, sandboxWireResponse)
			}))
			defer server.Close()
			client := NewClientWithApiKey("test-key", WithBaseUrl(server.URL))
			out, err := client.UpdateSandboxInstance(context.Background(), "sbi-test", body)
			if err != nil {
				t.Fatal(err)
			}
			if out.ID != "sbi-test" {
				t.Fatal("native response identity lost")
			}
		})
	}
}
