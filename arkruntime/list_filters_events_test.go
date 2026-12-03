package arkruntime

import (
	"context"
	"io"
	"net/http"
	"net/http/httptest"
	"testing"

	env "github.com/volcengine/ark-runtime-go/arkruntime/model/environment"
	si "github.com/volcengine/ark-runtime-go/arkruntime/model/sandboxinstance"
)

func TestEnvironmentTagFilterQuery(t *testing.T) {
	for _, tag := range []string{"", "template", "environment"} {
		t.Run(tag, func(t *testing.T) {
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				q := r.URL.Query()
				if r.Method != http.MethodGet || r.URL.Path != environmentsPrefix || q.Get("tag") != tag || q.Get("page") != "filtered-page" || q.Get("limit") != "2" {
					t.Errorf("unexpected request: %s %s", r.Method, r.URL)
				}
				if tag == "" && q.Has("tag") {
					t.Error("omitted tag was sent")
				}
				w.Header().Set("Content-Type", "application/json")
				_, _ = io.WriteString(w, `{"data":[]}`)
			}))
			defer server.Close()
			params := &env.EnvironmentsListParams{Page: env.NewOptString("filtered-page"), Limit: env.NewOptInt32(2)}
			if tag != "" {
				params.Tag = env.NewOptListEnvironmentsQueryTag(env.ListEnvironmentsQueryTag(tag))
			}
			c := NewClientWithApiKey("test", WithBaseUrl(server.URL))
			if _, err := c.ListEnvironments(context.Background(), params); err != nil {
				t.Fatal(err)
			}
		})
	}
}

func TestSandboxListFiltersAndTypedEventResponse(t *testing.T) {
	const eventTime = "2026-11-16T00:00:00.123456Z"
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		if r.Method != http.MethodGet {
			t.Errorf("unexpected method: %s", r.Method)
		}
		switch r.URL.Path {
		case "/sandbox_instances":
			q := r.URL.Query()
			if q.Get("instance_name") != "名字 + space" || q.Get("sandbox_id") != "sbi-logical" || q.Get("status") != "ready" || q.Get("limit") != "2" {
				t.Errorf("query lost filters: %s", r.URL)
			}
			_, _ = io.WriteString(w, `{"data":[],"next_page":""}`)
		case "/sandbox_instances/sbi-logical/events":
			_, _ = io.WriteString(w, `{"data":[{"id":"sbe-1","time":"2026-11-16T00:00:00.123456Z","event":"沙箱已暂停","event_type":"paused"},{"id":"sbe-2","time":"2026-11-16T00:00:00.123456Z","event":"未来事件","event_type":"future_stage"},{"id":"sbe-old","time":"2026-11-16T00:00:00.123456Z","event":"旧服务"}],"next_page":""}`)
		default:
			t.Errorf("unexpected path: %s", r.URL.Path)
		}
	}))
	defer server.Close()
	c := NewClientWithApiKey("test", WithBaseUrl(server.URL))
	_, err := c.ListSandboxInstances(context.Background(), &si.SandboxInstancesListParams{InstanceName: si.NewOptString("名字 + space"), SandboxID: si.NewOptString("sbi-logical"), Status: si.NewOptString("ready"), Limit: si.NewOptInt64(2)})
	if err != nil {
		t.Fatal(err)
	}
	events, err := c.ListSandboxInstanceEvents(context.Background(), &si.SandboxInstancesEventsParams{ID: "sbi-logical"})
	if err != nil {
		t.Fatal(err)
	}
	if len(events.Data) != 3 || events.Data[0].Time != eventTime || events.Data[0].Event != "沙箱已暂停" || events.Data[0].EventType.Value != "paused" || events.Data[1].EventType.Value != "future_stage" || events.Data[2].EventType.Set {
		t.Fatalf("event fields or legacy compatibility lost: %+v", events)
	}
}
