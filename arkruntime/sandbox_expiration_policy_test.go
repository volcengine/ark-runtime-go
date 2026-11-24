// Copyright (c) 2026 ByteDance Ltd. and/or its affiliates.
// SPDX-License-Identifier: Apache-2.0

package arkruntime

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	si "github.com/volcengine/ark-runtime-go/arkruntime/model/sandboxinstance"
)

func TestSandboxExpirationPolicyWireRoundTrip(t *testing.T) {
	for _, policy := range []si.ExpirationPolicy{"", si.ExpirationPolicyPause, si.ExpirationPolicyDelete} {
		t.Run(string(policy), func(t *testing.T) {
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				var body map[string]any
				if err := json.NewDecoder(r.Body).Decode(&body); err != nil {
					t.Error(err)
				}
				actual, present := body["expiration_policy"]
				if policy == "" {
					if present {
						t.Error("omitted policy was serialized")
					}
				} else if actual != string(policy) {
					t.Errorf("policy = %v", actual)
				}
				response := sandboxWireResponse
				if policy != "" {
					response = strings.Replace(response, `"ttl_seconds":600`, `"ttl_seconds":600,"expiration_policy":"`+string(policy)+`"`, 1)
				}
				w.Header().Set("Content-Type", "application/json")
				_, _ = w.Write([]byte(response))
			}))
			defer server.Close()
			client := NewClientWithApiKey("test-key", WithBaseUrl(server.URL))
			in := &si.CreateSandboxInstanceRequest{Name: "test", EnvironmentID: si.NewOptString("env-test")}
			if policy != "" {
				in.ExpirationPolicy = si.NewOptExpirationPolicy(policy)
			}
			out, err := client.CreateSandboxInstance(context.Background(), in, &si.SandboxInstancesCreateParams{IdempotencyKey: "policy-test"})
			if err != nil {
				t.Fatal(err)
			}
			actual, set := out.ExpirationPolicy.Get()
			if actual != policy || set != (policy != "") {
				t.Fatalf("decoded policy = %q, present=%v", actual, set)
			}
		})
	}
}

func TestUpdateSandboxExpirationPolicyWire(t *testing.T) {
	for _, policy := range []si.ExpirationPolicy{"", si.ExpirationPolicyPause, si.ExpirationPolicyDelete} {
		t.Run("update-"+string(policy), func(t *testing.T) {
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if r.Method != http.MethodPost || r.URL.Path != sandboxInstancesPrefix+"/sbi-test" {
					t.Errorf("unexpected route: %s %s", r.Method, r.URL.Path)
				}
				var body map[string]interface{}
				if err := json.NewDecoder(r.Body).Decode(&body); err != nil {
					t.Error(err)
				}
				actual, present := body["expiration_policy"]
				if present != (policy != "") || present && actual != string(policy) {
					t.Errorf("policy=%v, present=%v", actual, present)
				}
				if _, present := body["ttl_seconds"]; present {
					t.Error("policy update must not send TTL")
				}
				var response map[string]interface{}
				if err := json.Unmarshal([]byte(sandboxWireResponse), &response); err != nil {
					t.Error(err)
				}
				if policy != "" {
					response["expiration_policy"] = string(policy)
				}
				w.Header().Set("Content-Type", "application/json")
				if err := json.NewEncoder(w).Encode(response); err != nil {
					t.Error(err)
				}
			}))
			defer server.Close()
			client := NewClientWithApiKey("test-key", WithBaseUrl(server.URL))
			body := &si.UpdateSandboxInstanceRequest{Description: si.NewOptString("updated")}
			if policy != "" {
				body.ExpirationPolicy = si.NewOptExpirationPolicy(policy)
			}
			out, err := client.UpdateSandboxInstance(context.Background(), "sbi-test", body)
			if err != nil {
				t.Fatal(err)
			}
			actual, set := out.ExpirationPolicy.Get()
			if actual != policy || set != (policy != "") {
				t.Fatalf("decoded policy=%q, present=%v", actual, set)
			}
		})
	}
}

func TestUpdateSandboxRejectsInvalidExpirationPolicyBeforeHTTP(t *testing.T) {
	calls := 0
	server := httptest.NewServer(http.HandlerFunc(func(http.ResponseWriter, *http.Request) { calls++ }))
	defer server.Close()
	client := NewClientWithApiKey("test-key", WithBaseUrl(server.URL))
	for _, policy := range []si.ExpirationPolicy{"", "DELETE", "invalid"} {
		_, err := client.UpdateSandboxInstance(context.Background(), "sbi-test", &si.UpdateSandboxInstanceRequest{ExpirationPolicy: si.NewOptExpirationPolicy(policy)})
		if err == nil {
			t.Fatalf("accepted invalid policy %q", policy)
		}
	}
	if calls != 0 {
		t.Fatalf("sent %d invalid requests", calls)
	}
}
