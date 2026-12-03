// Copyright (c) 2026 ByteDance Ltd. and/or its affiliates.
// SPDX-License-Identifier: Apache-2.0

package arkruntime_test

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"reflect"
	"testing"
	"time"

	"github.com/volcengine/ark-runtime-go/arkruntime"
	"github.com/volcengine/ark-runtime-go/arkruntime/model"
	"github.com/volcengine/ark-runtime-go/arkruntime/model/audiogeneration"
)

func TestGenerateAudioScenes(t *testing.T) {
	nullSampleRate := audiogeneration.OptNilSampleRate{}
	nullSampleRate.SetToNull()
	nullRate := audiogeneration.OptNilRate{}
	nullRate.SetToNull()
	nullWatermark := audiogeneration.OptNilBool{}
	nullWatermark.SetToNull()

	tests := []struct {
		name     string
		request  audiogeneration.AudioGenerationRequest
		body     string
		response string
		check    func(*testing.T, *audiogeneration.AudioGenerationResponseWithHeader)
	}{
		{
			name: "reference",
			request: audiogeneration.AudioGenerationRequest{
				Model: "test-model",
				Content: []audiogeneration.Content{
					{OneOf: audiogeneration.NewTextContentContentSum(audiogeneration.TextContent{
						Type: audiogeneration.TextContentTypeText, Text: "Hello world",
					})},
					{OneOf: audiogeneration.NewAudioContentContentSum(audiogeneration.AudioContent{
						Type:     audiogeneration.AudioContentTypeAudioURL,
						AudioURL: audiogeneration.AudioURL{URL: "https://example.com/reference.wav"},
						Role:     audiogeneration.AudioRoleReferenceAudio,
					})},
				},
				AudioConfig: audiogeneration.NewOptNilAudioConfig(audiogeneration.AudioConfig{
					SampleRate: nullSampleRate, SpeechRate: audiogeneration.NewOptNilRate(0), LoudnessRate: nullRate,
				}),
				Watermark: audiogeneration.NewOptNilBool(false),
			},
			body:     `{"model":"test-model","content":[{"type":"text","text":"Hello world"},{"type":"audio_url","audio_url":{"url":"https://example.com/reference.wav"},"role":"reference_audio"}],"audio_config":{"sample_rate":null,"speech_rate":0,"loudness_rate":null},"watermark":false}`,
			response: `{"id":"audio-123","model":"returned-model","created":123,"content":{"audios":[{"url":"https://example.com/generated.wav"}]},"output_format":"wav","audio_config":{"sample_rate":44100,"speech_rate":0},"usage":{"duration_ms":1000,"final_duration_ms":0}}`,
			check: func(t *testing.T, res *audiogeneration.AudioGenerationResponseWithHeader) {
				content, ok := res.Content.Get()
				if !ok || len(content.Audios) != 1 || content.Audios[0].URL != "https://example.com/generated.wav" || content.Audios[0].Type.IsSet() {
					t.Fatalf("unexpected reference content: %+v", res.Content)
				}
				config, ok := res.AudioConfig.Get()
				if !ok || config.SampleRate.Or(0) != audiogeneration.SampleRate44100 || !config.SpeechRate.IsSet() || config.SpeechRate.Or(1) != 0 {
					t.Fatalf("unexpected audio config: %+v", res.AudioConfig)
				}
				usage, ok := res.Usage.Get()
				if !ok || usage.DurationMs.Or(0) != 1000 || !usage.FinalDurationMs.IsSet() || usage.FinalDurationMs.Or(1) != 0 {
					t.Fatalf("unexpected usage: %+v", res.Usage)
				}
			},
		},
		{
			name: "separation",
			request: audiogeneration.AudioGenerationRequest{
				Model: "test-model",
				Content: []audiogeneration.Content{
					{OneOf: audiogeneration.NewTextContentContentSum(audiogeneration.TextContent{
						Type: audiogeneration.TextContentTypeText, Text: "Separate speech and background music",
					})},
					{OneOf: audiogeneration.NewAudioContentContentSum(audiogeneration.AudioContent{
						Type:     audiogeneration.AudioContentTypeAudioURL,
						AudioURL: audiogeneration.AudioURL{URL: "https://example.com/mixed.wav"},
						Role:     audiogeneration.AudioRoleSeparateAudio,
					})},
				},
				Include:   audiogeneration.NewOptNilIncludeArray([]audiogeneration.Include{}),
				Watermark: nullWatermark,
			},
			body:     `{"model":"test-model","content":[{"type":"text","text":"Separate speech and background music"},{"type":"audio_url","audio_url":{"url":"https://example.com/mixed.wav"},"role":"separate_audio"}],"include":[],"watermark":null}`,
			response: `{"id":"audio-123","model":"returned-model","created":123,"content":{"audios":[{"url":"https://example.com/speaker.wav","type":"speaker","description":"Voice"},{"url":"https://example.com/ambient.wav","type":"ambient","description":"Model-defined track"}]},"subtitle":false,"usage":{}}`,
			check: func(t *testing.T, res *audiogeneration.AudioGenerationResponseWithHeader) {
				content, ok := res.Content.Get()
				if !ok || len(content.Audios) != 2 || content.Audios[0].Type.Or("") != "speaker" || content.Audios[1].Type.Or("") != "ambient" || content.Audios[1].Description.Or("") != "Model-defined track" {
					t.Fatalf("unexpected separation content: %+v", res.Content)
				}
				usage, ok := res.Usage.Get()
				if !ok || usage.DurationMs.IsSet() || usage.FinalDurationMs.IsSet() {
					t.Fatalf("unexpected omitted usage counters: %+v", res.Usage)
				}
				if subtitle, ok := res.Subtitle.Get(); !ok || bool(subtitle) {
					t.Fatalf("subtitle = %+v, want explicit false", res.Subtitle)
				}
			},
		},
		{
			name: "dubbing",
			request: audiogeneration.AudioGenerationRequest{
				Model: "test-model",
				Content: []audiogeneration.Content{{OneOf: audiogeneration.NewVideoContentContentSum(audiogeneration.VideoContent{
					Type:     audiogeneration.VideoContentTypeVideoURL,
					VideoURL: audiogeneration.VideoURL{URL: "https://example.com/input.mp4"},
					Role:     audiogeneration.VideoRoleDubbingVideo,
				})}},
				DubbingConfig: audiogeneration.NewOptNilDubbingConfig(audiogeneration.DubbingConfig{
					TargetLanguage: audiogeneration.TargetLanguageEn,
					Glossaries:     audiogeneration.NewOptNilGlossaries(audiogeneration.Glossaries{{Source: "方舟", Target: "Ark"}}),
				}),
				OutputFormat: audiogeneration.NewOptNilOutputFormat(audiogeneration.OutputFormatOggOpus),
				AudioConfig:  audiogeneration.NewOptNilAudioConfig(audiogeneration.AudioConfig{SampleRate: audiogeneration.NewOptNilSampleRate(audiogeneration.SampleRate48000)}),
				Include: audiogeneration.NewOptNilIncludeArray([]audiogeneration.Include{
					audiogeneration.IncludeVideoURL, audiogeneration.IncludeSubtitlesSrt, audiogeneration.IncludeSubtitlesSourceJsonl,
				}),
			},
			body:     `{"model":"test-model","content":[{"type":"video_url","video_url":{"url":"https://example.com/input.mp4"},"role":"dubbing_video"}],"dubbing_config":{"target_language":"en","glossaries":[{"source":"方舟","target":"Ark"}]},"output_format":"ogg_opus","audio_config":{"sample_rate":48000},"include":["video_url","subtitles.srt","subtitles_source.jsonl"]}`,
			response: `{"id":"audio-123","model":"returned-model","created":123,"content":{"video_url":"https://example.com/dubbed.mp4","audios":[{"url":"https://example.com/dubbed.ogg"}],"subtitles":[{"format":"srt","url":"https://example.com/en.srt"}],"subtitles_source":[{"format":"jsonl","url":"https://example.com/source.jsonl"}]},"dubbing_config":{"target_language":"en"},"output_format":"ogg_opus"}`,
			check: func(t *testing.T, res *audiogeneration.AudioGenerationResponseWithHeader) {
				content, ok := res.Content.Get()
				if !ok || content.VideoURL.Or("") != "https://example.com/dubbed.mp4" || len(content.Subtitles) != 1 || content.Subtitles[0].Format != "srt" || len(content.SubtitlesSource) != 1 || content.SubtitlesSource[0].URL != "https://example.com/source.jsonl" {
					t.Fatalf("unexpected dubbing content: %+v", res.Content)
				}
				config, ok := res.DubbingConfig.Get()
				if !ok || config.TargetLanguage != audiogeneration.TargetLanguageEn || res.OutputFormat.Or("") != audiogeneration.OutputFormatOggOpus {
					t.Fatalf("unexpected dubbing config/format: %+v / %+v", res.DubbingConfig, res.OutputFormat)
				}
			},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			apiKey := newAudioTestAPIKey(t)
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if r.Method != http.MethodPost || r.URL.RequestURI() != "/api/v3/contents/generations" {
					t.Errorf("request = %s %s, want POST /api/v3/contents/generations", r.Method, r.URL.RequestURI())
				}
				if r.Header.Get("Authorization") != "Bearer "+apiKey {
					t.Error("Authorization header does not match the generated test credential")
				}
				for key, want := range map[string]string{
					"Content-Type": "application/json",
					"Accept":       "application/json", "X-Test-Header": "audio-test",
				} {
					if got := r.Header.Get(key); got != want {
						t.Errorf("%s = %q, want %q", key, got, want)
					}
				}
				if r.Header.Get(model.ClientRequestHeader) == "" {
					t.Error("missing client request ID")
				}
				var got, want interface{}
				if err := json.NewDecoder(r.Body).Decode(&got); err != nil {
					t.Errorf("decode request: %v", err)
				}
				if err := json.Unmarshal([]byte(tt.body), &want); err != nil {
					t.Errorf("decode expected request: %v", err)
				}
				if !reflect.DeepEqual(got, want) {
					t.Errorf("request body = %#v, want %#v", got, want)
				}
				w.Header().Set("Content-Type", "application/json")
				w.Header().Set(model.ServerRequestHeader, "server-request-id")
				_, _ = io.WriteString(w, tt.response)
			}))
			defer server.Close()
			client := arkruntime.NewClientWithApiKey(apiKey, arkruntime.WithBaseUrl(server.URL+"/api/v3"), arkruntime.WithRetryTimes(0))
			res, err := client.GenerateAudio(context.Background(), &tt.request, arkruntime.WithCustomHeader("X-Test-Header", "audio-test"))
			if err != nil {
				t.Fatalf("GenerateAudio() error = %v", err)
			}
			if res.ID != "audio-123" || res.Model != "returned-model" || res.Created != 123 || res.GetHeader().Get(model.ServerRequestHeader) != "server-request-id" {
				t.Fatalf("unexpected response/headers: %+v / %+v", res, res.GetHeader())
			}
			tt.check(t, res)
		})
	}
}

func TestGenerateAudioAPIError(t *testing.T) {
	const requestID = "error-request-id"
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		w.Header().Set(model.ServerRequestHeader, requestID)
		w.WriteHeader(http.StatusBadRequest)
		_, _ = io.WriteString(w, `{"error":{"code":"InvalidParameter","message":"Unsupported watermark","param":"watermark","type":"invalid_request_error"}}`)
	}))
	defer server.Close()
	client := arkruntime.NewClientWithApiKey(newAudioTestAPIKey(t), arkruntime.WithBaseUrl(server.URL), arkruntime.WithRetryTimes(0))
	res, err := client.GenerateAudio(context.Background(), &audiogeneration.AudioGenerationRequest{Model: "test-model"})
	var apiErr *model.APIError
	if !errors.As(err, &apiErr) {
		t.Fatalf("error = %v, want *model.APIError", err)
	}
	if apiErr.Code != "InvalidParameter" || apiErr.Message != "Unsupported watermark" || apiErr.Param == nil || *apiErr.Param != "watermark" || apiErr.Type != "invalid_request_error" || apiErr.HTTPStatusCode != http.StatusBadRequest || apiErr.RequestId != requestID {
		t.Fatalf("unexpected API error: %+v", apiErr)
	}
	if apiErr.ResponseHeader.Get(model.ServerRequestHeader) != requestID || res.GetHeader().Get(model.ServerRequestHeader) != requestID {
		t.Fatalf("missing error response headers: %+v / %+v", apiErr.ResponseHeader, res.GetHeader())
	}
}

func TestGenerateAudioCancellation(t *testing.T) {
	started := make(chan struct{})
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_, _ = io.Copy(io.Discard, r.Body)
		close(started)
		<-r.Context().Done()
	}))
	defer server.Close()
	client := arkruntime.NewClientWithApiKey(newAudioTestAPIKey(t), arkruntime.WithBaseUrl(server.URL), arkruntime.WithRetryTimes(0))
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	done := make(chan error, 1)
	go func() {
		_, err := client.GenerateAudio(ctx, &audiogeneration.AudioGenerationRequest{Model: "test-model"})
		done <- err
	}()
	select {
	case <-started:
	case <-ctx.Done():
		t.Fatal("request did not reach server")
	}
	cancel()
	select {
	case err := <-done:
		if !errors.Is(err, context.Canceled) {
			t.Fatalf("error = %v, want context.Canceled", err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("GenerateAudio did not return after cancellation")
	}
}

func TestGenerateAudioNilRequest(t *testing.T) {
	client := arkruntime.NewClientWithApiKey(newAudioTestAPIKey(t))
	res, err := client.GenerateAudio(context.Background(), nil)
	if err == nil || err.Error() != "missing required request body" || res != nil {
		t.Fatalf("GenerateAudio(nil) = %v, %v, want nil response and missing body error", res, err)
	}
}

// newAudioTestAPIKey creates a fresh fake credential used only by local test servers.
func newAudioTestAPIKey(t *testing.T) string {
	t.Helper()
	var key [16]byte
	if _, err := rand.Read(key[:]); err != nil {
		t.Fatalf("generate test credential: %v", err)
	}
	return hex.EncodeToString(key[:])
}
