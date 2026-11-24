package arkruntime

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/volcengine/ark-runtime-go/arkruntime/model"
	sm "github.com/volcengine/ark-runtime-go/arkruntime/model/sandboxmetric"
)

const metricQuerySingle = "single"

const metricFixture = `{"timestamp":"2038-01-19T03:14:08Z","timestamp_unix":2147483648,"cpu_count":2,"cpu_used_pct":0,"mem_used":0,"mem_total":4294967296,"mem_cache":0,"disk_used":1,"disk_total":10737418240}`

func TestSandboxMetricsWireContract(t *testing.T) {
	for _, kind := range []string{"list", metricQuerySingle, "empty"} {
		t.Run(kind, func(t *testing.T) {
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if r.Method != http.MethodGet || r.Header.Get("Authorization") != sandboxTestBearer || r.Header.Get("X-API-Key") != "" {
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
					_, _ = w.Write([]byte(`{"data":{"sbi-one":` + metricFixture + `}}`))
				} else {
					if r.URL.EscapedPath() != "/api/v3/sandbox_instances/owned%2Fvalue/metrics" {
						t.Errorf("bad path escaping %s", r.URL.EscapedPath())
					}
					if kind == metricQuerySingle && (r.URL.Query().Get("start") != "0" || r.URL.Query().Get("end") != "2147483648") {
						t.Errorf("times not preserved %s", r.URL)
					}
					if kind == "empty" && r.URL.RawQuery != "" {
						t.Error("omitted times must not become zero")
					}
					data := "[]"
					if kind == metricQuerySingle {
						data = "[" + metricFixture + "]"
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
				if kind == metricQuerySingle {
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

func TestSandboxMetricsInvalidQueryDoesNotSendHTTP(t *testing.T) {
	client := NewClientWithApiKey("unused", WithBaseUrl("http://127.0.0.1:1"), WithRetryTimes(0))
	for _, ids := range [][]string{nil, {"sbi-one", "sbi-one"}, {""}, {" sbi-one"}, {"sbi-one,sbi-two"}, make([]string, 101)} {
		if _, err := client.ListSandboxMetrics(context.Background(), &sm.SandboxMetricsListParams{Ids: ids}); err == nil {
			t.Fatal("invalid ids accepted")
		}
	}
	if _, err := client.GetSandboxMetrics(context.Background(), &sm.SandboxMetricsRetrieveParams{ID: "owned", Start: sm.NewOptInt64(2), End: sm.NewOptInt64(1)}); err == nil {
		t.Fatal("invalid interval accepted")
	}
}

func TestSandboxMetricsNativeErrorRemainsStructured(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("X-Request-Id", "metrics-test")
		w.WriteHeader(429)
		_, _ = w.Write([]byte(`{"error":{"code":"limit","message":"rate limited","type":"Too Many Requests"}}`))
	}))
	defer server.Close()
	c := NewClientWithApiKey("test-key", WithBaseUrl(server.URL+"/api/v3"), WithRetryTimes(0))
	_, err := c.GetSandboxMetrics(context.Background(), &sm.SandboxMetricsRetrieveParams{ID: "sbi-owned"})
	var apiErr *model.APIError
	if !errors.As(err, &apiErr) || apiErr.HTTPStatusCode != 429 || apiErr.Code != "limit" || apiErr.Message != "rate limited" || apiErr.RequestId != "metrics-test" {
		t.Fatalf("lost structured error: %v", err)
	}
}
