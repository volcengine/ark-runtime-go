package arkruntime

import (
	"context"
	"io"
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/volcengine/ark-runtime-go/arkruntime/model/environment"
)

func TestListEnvironmentsCatalogWire(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodGet || r.URL.Path != "/environments" || r.URL.Query().Get("limit") != "2" {
			t.Errorf("unexpected request: %s %s", r.Method, r.URL)
		}
		w.Header().Set("Content-Type", "application/json")
		if r.URL.Query().Get("page") == "next" {
			_, _ = io.WriteString(w, `{"data":[]}`)
			return
		}
		_, _ = io.WriteString(w, `{"data":[{"id":"preset-code","type":"environment","name":"Code","tag":"template","template_version":"1.10","created_at":"2026-11-16T00:00:00Z","updated_at":"2026-11-16T00:00:00Z"},{"id":"env-custom","type":"environment","name":"Custom","tag":"environment","created_at":"2026-11-16T00:00:00Z","updated_at":"2026-11-16T00:00:00Z"}],"next_page":"next"}`)
	}))
	defer server.Close()
	client := NewClientWithApiKey("test", WithBaseUrl(server.URL))
	params := &environment.EnvironmentsListParams{Limit: environment.NewOptInt32(2)}
	page, err := client.ListEnvironments(context.Background(), params)
	if err != nil {
		t.Fatal(err)
	}
	if len(page.Data) != 2 || string(page.Data[0].Tag.Value) != "template" || page.Data[0].TemplateVersion.Value != "1.10" || string(page.Data[1].Tag.Value) != "environment" || page.Data[1].TemplateVersion.Set {
		t.Fatalf("catalog fields lost: %+v", page.Data)
	}
	params.Page = page.NextPage
	last, err := client.ListEnvironments(context.Background(), params)
	if err != nil {
		t.Fatal(err)
	}
	if len(last.Data) != 0 || last.NextPage.Set {
		t.Fatalf("unexpected final page: %+v", last)
	}
}
