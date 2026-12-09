// Copyright (c) 2026 ByteDance Ltd. and/or its affiliates.
// SPDX-License-Identifier: Apache-2.0

package arkruntime

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"reflect"
	"testing"

	"github.com/volcengine/ark-runtime-go/arkruntime/model"
	"github.com/volcengine/ark-runtime-go/arkruntime/model/systemone"
)

const (
	systemOneBetaHeader = "ark-beta-systemone-api"
	systemOneBetaValue  = "true"
)

const systemOneRequestJSON = `{"model":"test-model","state":"hello","questions":{"q":{"type":"noul"},"c":{"type":"choice","criteria":{"":null,"no":{"reason":"no"}}},"s":{"type":"score","criteria":["low",{"level":1}]}}}`
const systemOneResponseJSON = `{"id":"request-test","model":"test-model","answers":{"q":{"type":"noul","noul":0},"c":{"type":"choice","choice":"","probabilities":{"":1,"no":0},"confidence":1},"s":{"type":"score","score":0.5,"probabilities":{"0":0.5,"1":0.5},"confidence":0,"legend":{"0":"low","1":{"level":1}}}},"usage":{"input_tokens":7,"output_tokens":0,"input_tokens_details":{"cached_tokens":4,"text_tokens":5,"image_tokens":2,"audio_tokens":0,"future_detail":1},"future_counter":3}}`

func TestEvaluateSystemOneWire(t *testing.T) {
	states := []string{
		`"hello"`, `{}`, `[]`, `["one","two"]`,
		`[{"file_id":"INV-1","amount":49,"extra":null}]`,
		`[{"type":"image","image_url":"data:image/png;base64,AQID","detail":"low"}]`,
		`[{"type":"video","video_url":"https://example.com/video.mp4","fps":0.2}]`,
		`[{"type":"audio","file_id":"file-test"}]`,
	}
	for _, version := range []string{"v1", "v3"} {
		for _, state := range states {
			t.Run(version+"/"+state, func(t *testing.T) {
				var request systemone.SystemOneRequest
				if err := json.Unmarshal([]byte(systemOneRequestJSON), &request); err != nil {
					t.Fatal(err)
				}
				if err := json.Unmarshal([]byte(state), &request.State); err != nil {
					t.Fatal(err)
				}
				server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
					if r.Method != http.MethodPost || r.URL.Path != "/api/"+version+"/systemone" {
						t.Errorf("unexpected method/path: %s %s", r.Method, r.URL.Path)
					}
					if r.Header.Get(systemOneBetaHeader) != systemOneBetaValue || r.Header.Get("Authorization") != "Bearer placeholder" {
						t.Error("missing beta/auth headers")
					}
					if r.Header.Get("Content-Type") != "application/json" {
						t.Error("wrong content type")
					}
					body, err := io.ReadAll(r.Body)
					if err != nil {
						t.Error(err)
					}
					var wantJSON map[string]any
					if err := json.Unmarshal([]byte(systemOneRequestJSON), &wantJSON); err != nil {
						t.Error(err)
					}
					var expectedState any
					if err := json.Unmarshal([]byte(state), &expectedState); err != nil {
						t.Error(err)
					}
					wantJSON["state"] = expectedState
					var gotJSON any
					if err := json.Unmarshal(body, &gotJSON); err != nil {
						t.Error(err)
					}
					if !reflect.DeepEqual(gotJSON, wantJSON) {
						t.Errorf("body changed: %s", body)
					}
					w.Header().Set("Content-Type", "application/json")
					w.Header().Set("X-Request-Id", "request-test")
					_, _ = io.WriteString(w, systemOneResponseJSON)
				}))
				defer server.Close()
				client := NewClientWithApiKey("placeholder", WithBaseUrl(server.URL+"/api/"+version))
				got, err := client.EvaluateSystemOne(context.Background(), &request, WithCustomHeader(systemOneBetaHeader, systemOneBetaValue))
				if err != nil {
					t.Fatal(err)
				}
				if got.GetHeader().Get("X-Request-Id") != "request-test" || got.ID != "request-test" {
					t.Fatalf("lost request ID: header=%q id=%q", got.GetHeader().Get("X-Request-Id"), got.ID)
				}
				usage := got.Usage
				details := usage.InputTokensDetails
				if usage.InputTokens != 7 || details.CachedTokens != 4 || details.TextTokens != 5 || details.ImageTokens != 2 || details.AudioTokens != 0 {
					t.Fatalf("usage decoded as %+v", usage)
				}
				data, err := json.Marshal(&got.SystemOneResponse)
				if err != nil {
					t.Fatal(err)
				}
				var actual, expected any
				if err := json.Unmarshal(data, &actual); err != nil {
					t.Fatal(err)
				}
				if err := json.Unmarshal([]byte(systemOneResponseJSON), &expected); err != nil {
					t.Fatal(err)
				}
				// SDK response decoders ignore unknown usage fields for forward compatibility.
				expectedUsage := expected.(map[string]any)["usage"].(map[string]any)
				delete(expectedUsage, "future_counter")
				delete(expectedUsage["input_tokens_details"].(map[string]any), "future_detail")
				if !reflect.DeepEqual(actual, expected) {
					t.Fatalf("response changed: %s", data)
				}
			})
		}
	}
}

func TestEvaluateSystemOneError(t *testing.T) {
	for _, tc := range []struct{ code, param string }{
		{"InvalidParameter", `questions["q"].criteria`},
		// Input content moderation blocks the whole request body.
		{"InputTextSensitiveContentDetected", "body"},
	} {
		t.Run(tc.code, func(t *testing.T) {
			calls := 0
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				calls++
				if r.Header.Get("ark-beta-systemone-api") != "" {
					t.Error("beta header must remain opt-in")
				}
				body, err := json.Marshal(map[string]any{"error": map[string]string{
					"code": tc.code, "message": "rejected. Request id: error-request", "param": tc.param, "type": "BadRequest",
				}})
				if err != nil {
					t.Error(err)
				}
				w.Header().Set("Content-Type", "application/json")
				w.Header().Set("X-Request-Id", "error-request")
				w.WriteHeader(http.StatusBadRequest)
				_, _ = w.Write(body)
			}))
			defer server.Close()
			client := NewClientWithApiKey("placeholder", WithBaseUrl(server.URL+"/api/v3"))
			var request systemone.SystemOneRequest
			if err := json.Unmarshal([]byte(systemOneRequestJSON), &request); err != nil {
				t.Fatal(err)
			}
			_, err := client.EvaluateSystemOne(context.Background(), &request)
			var apiErr *model.APIError
			if !errors.As(err, &apiErr) || apiErr.Code != tc.code || apiErr.RequestId != "error-request" {
				t.Fatalf("unexpected error: %v", err)
			}
			if apiErr.Param == nil || *apiErr.Param != tc.param {
				t.Fatalf("lost error field: %v", apiErr.Param)
			}
			if calls != 1 {
				t.Fatalf("400 retried: %d calls", calls)
			}
		})
	}
}
