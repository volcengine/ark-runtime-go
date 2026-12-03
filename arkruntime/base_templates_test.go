package arkruntime

import (
	"context"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"testing"

	bt "github.com/volcengine/ark-runtime-go/arkruntime/model/basetemplate"
	si "github.com/volcengine/ark-runtime-go/arkruntime/model/sandboxinstance"
)

const baseTemplateFixture = `{"template_id":"preset","version":"1.10","name":"code","description":"","config":{"type":"cloud","template_id":"base","spec":"1x"},"created_at":"2026-11-11T00:00:00Z","preset":true}`
const baseTemplateTestVersion = "1.10"

func TestBaseTemplatesHTTPContract(t *testing.T) {
	for _, tc := range []struct {
		path, query, response string
		call                  func(*Client) error
	}{
		{"/base_templates", "limit=2&page=p", `{"data":[],"next_page":""}`, func(c *Client) error {
			_, e := c.ListBaseTemplates(context.Background(), &bt.BaseTemplatesListParams{Limit: bt.NewOptInt64(2), Page: bt.NewOptString("p")})
			return e
		}},
		{"/base_templates/preset", "", baseTemplateFixture, func(c *Client) error { _, e := c.GetBaseTemplate(context.Background(), "preset"); return e }},
		{"/base_templates/preset/versions", "limit=1", `{"data":[` + baseTemplateFixture + `],"next_page":"next"}`, func(c *Client) error {
			_, e := c.ListBaseTemplateVersions(context.Background(), &bt.BaseTemplatesVersionsParams{TemplateID: "preset", Limit: bt.NewOptInt64(1)})
			return e
		}},
		{"/base_templates/preset/versions/1.10", "", baseTemplateFixture, func(c *Client) error {
			out, e := c.GetBaseTemplateVersion(context.Background(), "preset", baseTemplateTestVersion)
			if e == nil && out.Version != baseTemplateTestVersion {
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

func TestSandboxTemplateSourceWireAndValidation(t *testing.T) {
	in := &si.CreateSandboxInstanceRequest{Name: "template", TemplateID: si.NewOptString("preset"), TemplateVersion: si.NewOptString(baseTemplateTestVersion)}
	data, err := json.Marshal(in)
	if err != nil {
		t.Fatal(err)
	}
	var fields map[string]any
	if err = json.Unmarshal(data, &fields); err != nil {
		t.Fatal(err)
	}
	if _, ok := fields["environment_id"]; ok {
		t.Fatal("omitted environment source must not be emitted")
	}
	if fields["template_id"] != "preset" || fields["template_version"] != baseTemplateTestVersion {
		t.Fatalf("bad source: %s", data)
	}
	if err = validateSandboxSource(in); err != nil {
		t.Fatal(err)
	}
	in.EnvironmentID = si.NewOptString("env")
	if validateSandboxSource(in) == nil {
		t.Fatal("mixed sources accepted")
	}
	in.EnvironmentID.Reset()
	in.TemplateID.Reset()
	if validateSandboxSource(in) == nil {
		t.Fatal("version without template accepted")
	}
	in.TemplateVersion.Reset()
	in.EnvironmentID = si.NewOptString("env")
	if err = validateSandboxSource(in); err != nil {
		t.Fatal(err)
	}
	in.EnvironmentID = si.NewOptString("")
	if validateSandboxSource(in) == nil {
		t.Fatal("empty source accepted")
	}
}
