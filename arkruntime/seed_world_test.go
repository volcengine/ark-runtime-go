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
	"net/url"
	"reflect"
	"testing"

	"github.com/go-faster/jx"

	"github.com/volcengine/ark-runtime-go/arkruntime/model"
	"github.com/volcengine/ark-runtime-go/arkruntime/model/seedworld"
)

const seedWorldJSONContentType = "application/json"

type seedWorldHTTPExchange struct {
	method, path, body, response string
	query                        url.Values
	status                       int
	customHeader                 string
}

func seedWorldTestTransport(t *testing.T, token string, exchanges []seedWorldHTTPExchange) ConfigOption {
	t.Helper()
	next := 0
	t.Cleanup(func() {
		if next != len(exchanges) {
			t.Errorf("sent %d requests, want %d", next, len(exchanges))
		}
	})
	return WithHTTPClient(&http.Client{Transport: streamTestTransport(func(r *http.Request) (*http.Response, error) {
		if next >= len(exchanges) {
			t.Fatalf("unexpected request: %s %s", r.Method, r.URL)
		}
		want := exchanges[next]
		next++
		if r.URL.Scheme != "https" || r.URL.Host != "ark.example" || r.Method != want.method || r.URL.EscapedPath() != "/api/v3"+want.path {
			t.Errorf("request %s %s, want %s https://ark.example/api/v3%s", r.Method, r.URL, want.method, want.path)
		}
		if query := r.URL.Query(); !reflect.DeepEqual(query, want.query) && (len(query) != 0 || len(want.query) != 0) {
			t.Errorf("query = %v, want %v", query, want.query)
		}
		if r.Header.Get("Authorization") != "Bearer "+token || r.Header.Get(model.ClientRequestHeader) == "" || r.Header.Get("Accept") != seedWorldJSONContentType || r.Header.Get("X-Test") != want.customHeader {
			t.Errorf("unexpected request headers: %v", r.Header)
		}
		if want.body == "" {
			if r.Body != nil && r.Body != http.NoBody {
				t.Error("expected a bodyless request")
				r.Body.Close()
			}
		} else {
			if r.Header.Get("Content-Type") != seedWorldJSONContentType || r.Body == nil {
				t.Fatal("expected a JSON request body")
			}
			defer r.Body.Close()
			var got, expected any
			if err := json.NewDecoder(r.Body).Decode(&got); err != nil {
				t.Fatal(err)
			}
			if err := json.Unmarshal([]byte(want.body), &expected); err != nil {
				t.Fatal(err)
			}
			if !reflect.DeepEqual(got, expected) {
				t.Errorf("body = %v, want %s", got, want.body)
			}
		}

		w := httptest.NewRecorder()
		w.Header().Set(model.ServerRequestHeader, "req-seed-world")
		status := want.status
		if status == 0 {
			status = http.StatusOK
		}
		w.WriteHeader(status)
		_, _ = io.WriteString(w, want.response)
		return w.Result(), nil
	})})
}

func TestSeedWorldRealtimeHTTP(t *testing.T) {
	const worldID = "w/a ?%"
	const sessionID = "s/a ?%"
	client := NewClientWithApiKey("key", WithBaseUrl("https://ark.example/api/v3"), seedWorldTestTransport(t, "key", []seedWorldHTTPExchange{
		{method: http.MethodPost, path: "/seed_world/worlds",
			body:     `{"model":"ep-world","content":[{"type":"text","text":"A forest"}],"perspective":"first_person"}`,
			response: `{"world_id":"w/a ?%"}`},
		{method: http.MethodGet, path: "/seed_world/worlds/w%2Fa%20%3F%25",
			response: `{"world_id":"w/a ?%","model":"ep-world","status":"succeeded","created_at":100,"updated_at":101}`},
		{method: http.MethodPost, path: "/seed_world/sessions",
			body:     `{"world_id":"w/a ?%","max_duration":15,"watermark":false}`,
			response: `{"session_id":"s/a ?%","connection_config":{"app_id":"app","room_id":"room","user_id":"user"},"connection_token":{"value":"token","expires_at":120},"resolution":"720p","max_duration":15,"watermark":false}`},
		{method: http.MethodGet, path: "/seed_world/sessions/s%2Fa%20%3F%25",
			response: `{"session_id":"s/a ?%","world_id":"w/a ?%","status":"pending","error":null,"content":{},"usage":null,"model":"ep-world","max_duration":15,"resolution":"720p","ratio":"16:9","watermark":false,"created_at":101}`},
		{method: http.MethodDelete, path: "/seed_world/worlds/w%2Fa%20%3F%25"},
		{method: http.MethodGet, path: "/seed_world/worlds/w%2Fa%20%3F%25", status: http.StatusNotFound,
			response: `{"error":{"code":"ResourceNotFound","message":"World deleted","type":"NotFound","param":"world_id"}}`},
	}))

	ctx := context.Background()
	created, err := client.CreateSeedWorld(ctx, &seedworld.CreateSeedWorldRequest{
		Model: "ep-world",
		Content: []seedworld.SeedWorldInputContent{{
			OneOf: seedworld.NewSeedWorldTextContentSeedWorldInputContentSum(seedworld.SeedWorldTextContent{
				Type: seedworld.SeedWorldTextContentTypeText,
				Text: "A forest",
			}),
		}},
		Perspective: seedworld.NewOptSeedWorldPerspective(seedworld.SeedWorldPerspectiveFirstPerson),
	})
	if err != nil || created.WorldID != worldID || created.GetHeader().Get(model.ServerRequestHeader) != "req-seed-world" {
		t.Fatalf("create world: %+v, %v", created, err)
	}
	world, err := client.GetSeedWorld(ctx, worldID)
	if err != nil || world.WorldID != worldID || world.Status != seedworld.SeedWorldStatusSucceeded {
		t.Fatalf("get world: %+v, %v", world, err)
	}
	createdSession, err := client.CreateSeedWorldSession(ctx, &seedworld.CreateSeedWorldSessionRequest{
		WorldID:     worldID,
		MaxDuration: seedworld.NewOptInt32(15),
		Watermark:   seedworld.NewOptBool(false),
	})
	if err != nil || createdSession.SessionID != sessionID || createdSession.ConnectionToken.ExpiresAt != 120 || createdSession.ConnectionConfig.RoomID != "room" {
		t.Fatalf("create session: %+v, %v", createdSession, err)
	}
	session, err := client.GetSeedWorldSession(ctx, sessionID)
	if err != nil || session.WorldID != worldID || session.Status != seedworld.SeedWorldSessionStatusPending || session.Ratio != "16:9" || !session.Usage.Null || !session.Error.Null {
		t.Fatalf("get session: %+v, %v", session, err)
	}
	var missingRatio seedworld.GetSeedWorldSessionResponse
	if err := missingRatio.Decode(jx.DecodeStr(`{"session_id":"s","world_id":"w","status":"pending","content":{},"usage":null,"model":"ep-world","max_duration":15,"resolution":"720p","watermark":false,"created_at":101}`)); err == nil {
		t.Fatal("expected Decode error when ratio is missing")
	}
	if err := client.DeleteSeedWorld(ctx, worldID); err != nil {
		t.Fatalf("delete world with empty 200 response: %v", err)
	}
	_, err = client.GetSeedWorld(ctx, worldID)
	var apiErr *model.APIError
	if !errors.As(err, &apiErr) || apiErr.HTTPStatusCode != http.StatusNotFound || apiErr.Code != "ResourceNotFound" || apiErr.RequestId != "req-seed-world" {
		t.Fatalf("get deleted world: %v", err)
	}
}
