// Copyright (c) 2026 ByteDance Ltd. and/or its affiliates.
// SPDX-License-Identifier: Apache-2.0

package arkruntime

import (
	"bytes"
	"context"
	"encoding/base64"
	"encoding/binary"
	"image"
	"image/png"
	"io"
	"math"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/go-faster/jx"

	"github.com/volcengine/ark-runtime-go/arkruntime/model/responses"
)

func testPNGBytes(t *testing.T) []byte {
	t.Helper()
	var buf bytes.Buffer
	if err := png.Encode(&buf, image.NewRGBA(image.Rect(0, 0, 2, 2))); err != nil {
		t.Fatalf("encode png: %v", err)
	}
	return buf.Bytes()
}

type parsedWireField struct {
	num      uint32
	wireType uint8
	varint   uint64
	fixed64  uint64
	fixed32  uint32
	bytesVal []byte
}

func parseWireFields(t *testing.T, wire []byte) []parsedWireField {
	t.Helper()
	var fields []parsedWireField
	pos := 0
	for pos < len(wire) {
		tag, n := binary.Uvarint(wire[pos:])
		if n <= 0 {
			t.Fatalf("invalid varint tag at offset %d", pos)
		}
		pos += n
		f := parsedWireField{num: uint32(tag >> 3), wireType: uint8(tag & 7)}
		switch f.wireType {
		case 0:
			v, vn := binary.Uvarint(wire[pos:])
			if vn <= 0 {
				t.Fatalf("invalid varint value for field %d", f.num)
			}
			f.varint = v
			pos += vn
		case 1:
			if pos+8 > len(wire) {
				t.Fatalf("truncated fixed64 for field %d", f.num)
			}
			f.fixed64 = binary.LittleEndian.Uint64(wire[pos : pos+8])
			pos += 8
		case 2:
			l, ln := binary.Uvarint(wire[pos:])
			if ln <= 0 || pos+ln+int(l) > len(wire) {
				t.Fatalf("invalid length-delimited field %d", f.num)
			}
			pos += ln
			f.bytesVal = wire[pos : pos+int(l)]
			pos += int(l)
		case 5:
			if pos+4 > len(wire) {
				t.Fatalf("truncated fixed32 for field %d", f.num)
			}
			f.fixed32 = binary.LittleEndian.Uint32(wire[pos : pos+4])
			pos += 4
		default:
			t.Fatalf("unsupported wire type %d for field %d", f.wireType, f.num)
		}
		fields = append(fields, f)
	}
	return fields
}

func fieldsByNum(fields []parsedWireField, num uint32) []parsedWireField {
	var out []parsedWireField
	for _, f := range fields {
		if f.num == num {
			out = append(out, f)
		}
	}
	return out
}

func TestCreateResponsesStreamWithProtobufRequest(t *testing.T) {
	const sseMediaType = "text/event-stream"
	pngBytes := testPNGBytes(t)
	imgs := NewProtobufInlineImages()
	// Also test AddNamed("img-1") + Add() do not collide in the registry.
	toolImgRef := imgs.AddNamed("img-1", pngBytes)
	userImgRef := imgs.Add(pngBytes)
	if toolImgRef == userImgRef {
		t.Fatalf("AddNamed and Add collided: %q", toolImgRef)
	}

	var gotContentType string
	var gotAccept string
	var gotBody []byte
	var gotModHeader string

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		gotContentType = r.Header.Get("Content-Type")
		gotAccept = r.Header.Get("Accept")
		gotModHeader = r.Header.Get("x-ark-moderation-scene")
		var err error
		gotBody, err = io.ReadAll(r.Body)
		if err != nil {
			t.Errorf("read body: %v", err)
		}
		w.Header().Set("Content-Type", sseMediaType)
		w.WriteHeader(http.StatusOK)
		_, _ = io.WriteString(w, "event: response.reasoning_text.delta\n"+
			`data: {"type":"response.reasoning_text.delta","item_id":"rs_1","output_index":0,"content_index":0,"delta":"thinking","sequence_number":0}`+"\n\n"+
			"event: response.output_text.delta\n"+
			`data: {"type":"response.output_text.delta","item_id":"msg_1","output_index":1,"content_index":0,"delta":"ok","sequence_number":1}`+"\n\n"+
			"data: [DONE]\n\n")
	}))
	defer srv.Close()

	client := NewVolcClientWithApiKey("test-api-key", WithBaseUrl(srv.URL), WithRetryTimes(0))
	req := &responses.ResponsesRequest{
		Model:           "ep-pb-stream-test",
		Store:           responses.NewOptBool(false),
		MaxOutputTokens: responses.NewOptInt64(1024),
		Temperature:     responses.NewOptFloat64(0.5),
		TopP:            responses.NewOptFloat64(0.9),
		PromptCacheKey:  responses.NewOptString("session-key-1"),
		Thinking:        responses.NewOptThinking(responses.Thinking{Type: responses.NewOptThinkingMode(responses.ThinkingModeEnabled)}),
		Input: responses.NewInputItemArrayResponsesInput([]responses.InputItem{
			{OneOf: responses.NewItemEasyMessageInputItemSum(responses.ItemEasyMessage{
				Type:    responses.NewOptItemEasyMessageType(responses.ItemEasyMessageTypeMessage),
				Role:    responses.NewOptMessageRole(responses.MessageRoleSystem),
				Content: responses.NewStringMessageContent("system prompt"),
			})},
			{OneOf: responses.NewItemEasyMessageInputItemSum(responses.ItemEasyMessage{
				Role: responses.NewOptMessageRole(responses.MessageRoleUser),
				Content: responses.NewContentItemArrayMessageContent([]responses.ContentItem{
					{OneOf: responses.NewContentItemTextContentItemSum(responses.ContentItemText{
						Type: responses.ContentItemTextTypeInputText,
						Text: "look at this",
					})},
					{OneOf: responses.NewContentItemImageContentItemSum(responses.ContentItemImage{
						Type:            responses.ContentItemImageTypeInputImage,
						ImageURL:        responses.NewOptString(userImgRef),
						Detail:          responses.NewOptImageDetail(ProtobufImageDetailOriginal),
						ImagePixelLimit: responses.NewOptImagePixelLimit(responses.ImagePixelLimit{MaxPixels: responses.NewOptInt64(2000000)}),
					})},
				}),
			})},
			{OneOf: responses.NewItemFunctionToolCallOutputInputItemSum(responses.ItemFunctionToolCallOutput{
				Type:   responses.ItemFunctionToolCallOutputTypeFunctionCallOutput,
				CallID: responses.NewOptString("tool_call_0"),
				Output: responses.NewOptMessageContent(responses.NewContentItemArrayMessageContent([]responses.ContentItem{
					{OneOf: responses.NewContentItemTextContentItemSum(responses.ContentItemText{
						Type: responses.ContentItemTextTypeInputText,
						Text: "screenshot",
					})},
					{OneOf: responses.NewContentItemImageContentItemSum(responses.ContentItemImage{
						Type:     responses.ContentItemImageTypeInputImage,
						ImageURL: responses.NewOptString(toolImgRef),
						Detail:   responses.NewOptImageDetail(responses.ImageDetailXhigh),
					})},
				})),
			})},
			{OneOf: responses.NewItemEasyMessageInputItemSum(responses.ItemEasyMessage{
				Role:    responses.NewOptMessageRole(responses.MessageRoleAssistant),
				Partial: responses.NewOptBool(true),
				Content: responses.NewStringMessageContent("partial prefix"),
			})},
		}),
	}

	// Pass multiple WithProtobufRequest options + a nil option to verify composition and nil safety.
	stream, err := client.CreateResponsesStream(
		context.Background(),
		req,
		nil,
		WithProtobufRequest(WithProtobufInlineImages(imgs)),
		WithProtobufRequest(WithProtobufStop([]string{"</stop>"})),
		WithCustomHeader("x-ark-moderation-scene", "skip-ark-moderation"),
	)
	if err != nil {
		t.Fatalf("CreateResponsesStream failed: %v", err)
	}
	defer stream.Close()

	if gotContentType != ContentTypeProtobuf {
		t.Fatalf("Content-Type = %q, want %q", gotContentType, ContentTypeProtobuf)
	}
	if gotAccept != sseMediaType {
		t.Fatalf("Accept = %q, want %s", gotAccept, sseMediaType)
	}
	if gotModHeader != "skip-ark-moderation" {
		t.Fatalf("moderation header = %q", gotModHeader)
	}
	if bytes.Count(gotBody, pngBytes) != 2 {
		t.Fatalf("expected 2 raw PNG payloads in protobuf body, found %d", bytes.Count(gotBody, pngBytes))
	}
	if bytes.Contains(gotBody, []byte("ark-pb-bytes://")) {
		t.Fatalf("placeholder prefix leaked into wire payload")
	}
	if bytes.Contains(gotBody, []byte(base64.StdEncoding.EncodeToString(pngBytes))) {
		t.Fatalf("unexpected Base64 encoding found in protobuf body")
	}
	top := parseWireFields(t, gotBody)
	stops := fieldsByNum(top, 28)
	if len(stops) != 1 || string(stops[0].bytesVal) != "</stop>" {
		t.Fatalf("composed WithProtobufStop missing: %+v", stops)
	}

	var sawReasoning, sawText bool
	for {
		evt, recvErr := stream.Recv()
		if recvErr == io.EOF {
			break
		}
		if recvErr != nil {
			t.Fatalf("stream.Recv error: %v", recvErr)
		}
		if evt.OneOf.Type == responses.ResponseReasoningTextDeltaEventResponseStreamEventSum {
			sawReasoning = true
		}
		if evt.OneOf.Type == responses.ResponseTextDeltaEventResponseStreamEventSum {
			sawText = true
		}
	}
	if !sawReasoning || !sawText {
		t.Fatalf("expected both reasoning and text deltas, got reasoning=%v text=%v", sawReasoning, sawText)
	}
}

func TestCreateResponsesSyncWithProtobufRequestAndRetry(t *testing.T) {
	pngBytes := testPNGBytes(t)
	// Raw unpadded base64 with line breaks exercises decodeBase64DataURI normalization.
	rawB64 := base64.RawStdEncoding.EncodeToString(pngBytes)
	dataURI := "data:image/png;base64," + rawB64[:10] + "\n" + rawB64[10:]

	attempts := 0
	var bodies [][]byte
	var contentTypes []string
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		attempts++
		contentTypes = append(contentTypes, r.Header.Get("Content-Type"))
		b, _ := io.ReadAll(r.Body)
		bodies = append(bodies, b)
		if attempts == 1 {
			w.WriteHeader(http.StatusServiceUnavailable)
			_, _ = io.WriteString(w, `{"error":{"code":"ServiceUnavailable","message":"try again"}}`)
			return
		}
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusOK)
		_, _ = io.WriteString(w, `{"id":"resp_sync_1","object":"response","created_at":1,"model":"ep-sync","status":"completed","output":[]}`)
	}))
	defer srv.Close()

	client := NewVolcClientWithApiKey("test-api-key", WithBaseUrl(srv.URL), WithRetryTimes(1))
	req := &responses.ResponsesRequest{
		Model: "ep-sync",
		Store: responses.NewOptBool(false),
		Input: responses.NewInputItemArrayResponsesInput([]responses.InputItem{
			{OneOf: responses.NewItemEasyMessageInputItemSum(responses.ItemEasyMessage{
				Role: responses.NewOptMessageRole(responses.MessageRoleUser),
				Content: responses.NewContentItemArrayMessageContent([]responses.ContentItem{
					{OneOf: responses.NewContentItemImageContentItemSum(responses.ContentItemImage{
						Type:     responses.ContentItemImageTypeInputImage,
						ImageURL: responses.NewOptString(dataURI),
					})},
				}),
			})},
		}),
	}

	resp, err := client.CreateResponses(context.Background(), req, WithProtobufRequest())
	if err != nil {
		t.Fatalf("CreateResponses failed: %v", err)
	}
	if attempts != 2 {
		t.Fatalf("expected 2 attempts with retry, got %d", attempts)
	}
	for i, ct := range contentTypes {
		if ct != ContentTypeProtobuf {
			t.Fatalf("attempt %d Content-Type = %q, want %q", i+1, ct, ContentTypeProtobuf)
		}
	}
	if !bytes.Equal(bodies[0], bodies[1]) {
		t.Fatalf("retry payload diverged between attempt 1 (%d bytes) and attempt 2 (%d bytes)", len(bodies[0]), len(bodies[1]))
	}
	if resp.ID != "resp_sync_1" {
		t.Fatalf("resp.ID = %q, want resp_sync_1", resp.ID)
	}
	if !bytes.Contains(bodies[0], pngBytes) || bytes.Contains(bodies[0], []byte("data:image/png;base64,")) {
		t.Fatalf("data URI was not decoded into raw PNG bytes")
	}
	top := parseWireFields(t, bodies[0])
	streamFields := fieldsByNum(top, 8)
	if len(streamFields) != 1 || streamFields[0].varint != 0 {
		t.Fatalf("expected stream=false (tag 8, varint 0), got %+v", streamFields)
	}
}

func TestMarshalResponsesProtobufValidationErrors(t *testing.T) {
	baseReq := func() *responses.ResponsesRequest {
		return &responses.ResponsesRequest{
			Model: "ep-test",
			Store: responses.NewOptBool(false),
			Input: responses.NewStringResponsesInput("hello"),
		}
	}

	cases := []struct {
		name    string
		req     func() *responses.ResponsesRequest
		opts    []ProtobufRequestOption
		wantErr string
	}{
		{
			name:    "nil request",
			req:     func() *responses.ResponsesRequest { return nil },
			wantErr: "must not be nil",
		},
		{
			name: "missing input without previous_response_id",
			req: func() *responses.ResponsesRequest {
				return &responses.ResponsesRequest{Model: "ep-test"}
			},
			wantErr: "input must be set",
		},
		{
			name: "invalid caching mode",
			req: func() *responses.ResponsesRequest {
				r := baseReq()
				r.Caching = responses.NewOptResponseCaching(responses.ResponseCaching{
					Type: responses.NewOptCacheMode(responses.CacheMode("unknown")),
				})
				return r
			},
			wantErr: "unsupported CacheMode",
		},
		{
			name: "missing inline image placeholder",
			req: func() *responses.ResponsesRequest {
				r := baseReq()
				r.Input = responses.NewInputItemArrayResponsesInput([]responses.InputItem{
					{OneOf: responses.NewItemEasyMessageInputItemSum(responses.ItemEasyMessage{
						Role: responses.NewOptMessageRole(responses.MessageRoleUser),
						Content: responses.NewContentItemArrayMessageContent([]responses.ContentItem{
							{OneOf: responses.NewContentItemImageContentItemSum(responses.ContentItemImage{
								Type:     responses.ContentItemImageTypeInputImage,
								ImageURL: responses.NewOptString("ark-pb-bytes://missing"),
							})},
						}),
					})},
				})
				return r
			},
			wantErr: "not found in ProtobufInlineImages",
		},
		{
			name: "empty data URI bytes rejected",
			req: func() *responses.ResponsesRequest {
				r := baseReq()
				r.Input = responses.NewInputItemArrayResponsesInput([]responses.InputItem{
					{OneOf: responses.NewItemEasyMessageInputItemSum(responses.ItemEasyMessage{
						Role: responses.NewOptMessageRole(responses.MessageRoleUser),
						Content: responses.NewContentItemArrayMessageContent([]responses.ContentItem{
							{OneOf: responses.NewContentItemImageContentItemSum(responses.ContentItemImage{
								Type:     responses.ContentItemImageTypeInputImage,
								ImageURL: responses.NewOptString("data:image/png;base64,"),
							})},
						}),
					})},
				})
				return r
			},
			wantErr: "empty bytes",
		},
		{
			name: "knowledge_search max_keyword int32 overflow",
			req: func() *responses.ResponsesRequest {
				r := baseReq()
				r.Tools = []responses.Tool{{OneOf: responses.NewKnowledgeSearchToolToolSum(responses.KnowledgeSearchTool{
					Type:                responses.KnowledgeSearchToolTypeKnowledgeSearch,
					KnowledgeResourceID: "kb-1",
					MaxKeyword:          responses.NewOptInt64(math.MaxInt32 + 1),
				})}}
				return r
			},
			wantErr: "overflows int32",
		},
		{
			name: "mcp empty allowed_tools union rejected",
			req: func() *responses.ResponsesRequest {
				r := baseReq()
				r.Tools = []responses.Tool{{OneOf: responses.NewMcpToolToolSum(responses.McpTool{
					Type:         responses.McpToolTypeMcp,
					ServerLabel:  "srv",
					ServerURL:    "https://example.invalid",
					AllowedTools: responses.NewOptMcpAllowedTools(responses.McpAllowedTools{}),
				})}}
				return r
			},
			wantErr: "unsupported McpAllowedTools",
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			_, err := MarshalResponsesProtobuf(tc.req(), tc.opts...)
			if err == nil || !strings.Contains(err.Error(), tc.wantErr) {
				t.Fatalf("got err=%v, want substring %q", err, tc.wantErr)
			}
		})
	}

	t.Run("empty registered bytes rejected when registry supplied", func(t *testing.T) {
		imgs := NewProtobufInlineImages()
		ref := imgs.Add(nil)
		req := baseReq()
		req.Input = responses.NewInputItemArrayResponsesInput([]responses.InputItem{
			{OneOf: responses.NewItemEasyMessageInputItemSum(responses.ItemEasyMessage{
				Role: responses.NewOptMessageRole(responses.MessageRoleUser),
				Content: responses.NewContentItemArrayMessageContent([]responses.ContentItem{
					{OneOf: responses.NewContentItemImageContentItemSum(responses.ContentItemImage{
						Type:     responses.ContentItemImageTypeInputImage,
						ImageURL: responses.NewOptString(ref),
					})},
				}),
			})},
		})
		_, err := MarshalResponsesProtobuf(req, WithProtobufInlineImages(imgs))
		if err == nil || !strings.Contains(err.Error(), "empty bytes") {
			t.Fatalf("got err=%v, want empty bytes error", err)
		}
	})

	t.Run("WithExtraBody rejected with WithProtobufRequest", func(t *testing.T) {
		client := NewVolcClientWithApiKey("test-key", WithRetryTimes(0))
		_, err := client.CreateResponses(
			context.Background(),
			baseReq(),
			WithProtobufRequest(),
			WithExtraBody(map[string]interface{}{"stop": []string{"x"}}),
		)
		if err == nil || !strings.Contains(err.Error(), "WithExtraBody") {
			t.Fatalf("got err=%v, want WithExtraBody conflict error", err)
		}
	})
}

func TestMarshalResponsesProtobufFullFeatureSetAndWireVerification(t *testing.T) {
	exampleSession := responses.Session{}
	exampleSession.SetID(t.Name())
	req := &responses.ResponsesRequest{
		Model:              "ep-full",
		Store:              responses.NewOptBool(true),
		Stream:             responses.NewOptBool(true),
		MaxOutputTokens:    responses.NewOptInt64(2048),
		PreviousResponseID: responses.NewOptString("resp_prev_99"),
		Temperature:        responses.NewOptFloat64(0.3),
		TopP:               responses.NewOptFloat64(0.85),
		Instructions:       responses.NewOptString("be concise"),
		PromptCacheKey:     responses.NewOptString("user-42"),
		SafetyIdentifier:   responses.NewOptString("safe-1"),
		ParallelToolCalls:  responses.NewOptBool(true),
		MaxToolCalls:       responses.NewOptInt64(4),
		ExpireAt:           responses.NewOptInt64(1800000000),
		Caching: responses.NewOptResponseCaching(responses.ResponseCaching{
			Type:   responses.NewOptCacheMode(responses.CacheModeEnabled),
			Prefix: responses.NewOptBool(true),
		}),
		ContextManagement: responses.NewOptContextManagement(responses.ContextManagement{
			Edits: []responses.Edit{
				{OneOf: responses.NewClearToolUsesEditSum(responses.ClearToolUses{
					Type:            responses.ClearToolUsesTypeClearToolUses,
					ClearToolInputs: responses.ClearToolUsesInputs{ClearAll: responses.NewOptBool(true)},
					ExcludeTools:    []string{"keep_me"},
					Keep:            responses.NewOptToolUsesKeep(responses.ToolUsesKeep{Type: responses.ToolUsesKeepTypeToolUses, Value: 2}),
					Trigger:         responses.NewOptToolUsesTrigger(responses.ToolUsesTrigger{Type: responses.ToolUsesTriggerTypeToolUses, Value: 5}),
				})},
				{OneOf: responses.NewClearThinkingEditSum(responses.ClearThinking{
					Type: responses.ClearThinkingTypeClearThinking,
					Keep: responses.ClearThinkingKeep{All: responses.NewOptClearThinkingKeepAll(responses.ClearThinkingKeepAllAll)},
				})},
			},
		}),
		Session:     responses.NewOptSession(exampleSession),
		ServiceTier: responses.NewOptServiceTier(ProtobufServiceTierFast),
		Thinking:    responses.NewOptThinking(responses.Thinking{Type: responses.NewOptThinkingMode(responses.ThinkingModeAuto)}),
		Reasoning:   responses.NewOptReasoning(responses.Reasoning{Effort: responses.NewOptReasoningEffort(responses.ReasoningEffortHigh)}),
		Include:     []responses.ResponseIncludable{responses.ResponseIncludableReasoningEncryptedContent},
		Text: responses.NewOptResponseTextConfig(responses.ResponseTextConfig{
			Format: responses.TextFormat{
				Type:   responses.TextFormatTypeJSONSchema,
				Name:   responses.NewOptString("result"),
				Strict: responses.NewOptBool(true),
				Schema: responses.NewOptTextFormatSchema(responses.TextFormatSchema{
					"type":       jx.Raw(`"object"`),
					"properties": jx.Raw(`{"ok":{"type":"boolean"}}`),
				}),
			},
		}),
		Tools: []responses.Tool{
			{OneOf: responses.NewFunctionToolToolSum(responses.FunctionTool{
				Type:        responses.FunctionToolTypeFunction,
				Name:        "lookup",
				Description: responses.NewOptString("lookup item"),
				Parameters: responses.NewOptFunctionToolParameters(responses.FunctionToolParameters{
					"type":       jx.Raw(`"object"`),
					"properties": jx.Raw(`{"id":{"type":"string"}}`),
				}),
			})},
			{OneOf: responses.NewWebSearchToolToolSum(responses.WebSearchTool{
				Type:    responses.WebSearchToolTypeWebSearch,
				Limit:   responses.NewOptInt64(5),
				Sources: []responses.WebSearchSource{responses.WebSearchSourceDoubao},
				UserLocation: responses.NewOptUserLocation(responses.UserLocation{
					Type:     responses.UserLocationTypeApproximate,
					City:     responses.NewOptString("Beijing"),
					Timezone: responses.NewOptFloat64(8),
				}),
				Filters: responses.NewOptWebSearchFilters(responses.WebSearchFilters{
					AllowedDomains: []string{"example.com"},
					AuthInfoLevel:  responses.NewOptInt32(1),
				}),
				TimeRange: responses.NewOptString("OneWeek"),
			})},
			{OneOf: responses.NewImageProcessToolToolSum(responses.ImageProcessTool{
				Type:  responses.ImageProcessToolTypeImageProcess,
				Point: responses.NewOptImageProcessOptions(responses.ImageProcessOptions{Type: responses.NewOptString("enabled")}),
			})},
			{OneOf: responses.NewMcpToolToolSum(responses.McpTool{
				Type:            responses.McpToolTypeMcp,
				ServerLabel:     "catalog",
				ServerURL:       "https://example.invalid/mcp",
				Headers:         responses.NewOptMcpToolHeaders(responses.McpToolHeaders{"Accept": "application/json"}),
				AllowedTools:    responses.NewOptMcpAllowedTools(responses.NewStringArrayMcpAllowedTools([]string{"list"})),
				RequireApproval: responses.NewOptMcpRequireApproval(responses.NewMcpApprovalModeMcpRequireApproval(responses.McpApprovalModeNever)),
			})},
			{OneOf: responses.NewKnowledgeSearchToolToolSum(responses.KnowledgeSearchTool{
				Type:                responses.KnowledgeSearchToolTypeKnowledgeSearch,
				KnowledgeResourceID: "kb-1",
				Limit:               responses.NewOptInt64(3),
				DenseWeight:         responses.NewOptFloat64(0.5),
				MaxKeyword:          responses.NewOptInt64(8),
				DocFilter: responses.NewOptKnowledgeSearchToolDocFilter(responses.KnowledgeSearchToolDocFilter{
					"op":    jx.Raw(`"and"`),
					"items": jx.Raw(`[null,true,1,"x",{"nested":"y"}]`),
				}),
			})},
			{OneOf: responses.NewDoubaoAppToolToolSum(responses.DoubaoAppTool{
				Type: responses.DoubaoAppToolTypeDoubaoApp,
				Feature: responses.DoubaoAppFeature{
					Chat: responses.NewOptDoubaoAppFeatureItem(responses.DoubaoAppFeatureItem{
						Type: responses.NewOptDoubaoAppFeatureMode(responses.DoubaoAppFeatureModeEnabled),
					}),
				},
			})},
			{OneOf: responses.NewNamespaceToolToolSum(responses.NamespaceTool{
				Type: responses.NamespaceToolTypeNamespace,
				Name: "ns",
				Tools: []responses.FunctionTool{{
					Type: responses.FunctionToolTypeFunction,
					Name: "fn",
				}},
			})},
			{OneOf: responses.NewToolSearchToolToolSum(responses.ToolSearchTool{
				Type:      responses.ToolSearchToolTypeToolSearch,
				Execution: responses.NewOptNilToolSearchExecution(responses.ToolSearchExecutionServer),
			})},
		},
		ToolChoice: responses.NewOptToolChoice(responses.NewTypedToolChoiceToolChoice(responses.TypedToolChoice{
			OneOf: responses.NewToolChoiceFunctionTypedToolChoiceSum(responses.ToolChoiceFunction{
				Type: responses.ToolChoiceFunctionTypeFunction,
				Name: "lookup",
			}),
		})),
		Input: responses.NewInputItemArrayResponsesInput([]responses.InputItem{
			{OneOf: responses.NewItemEasyMessageInputItemSum(responses.ItemEasyMessage{
				Role: responses.NewOptMessageRole(responses.MessageRoleUser),
				Content: responses.NewContentItemArrayMessageContent([]responses.ContentItem{
					{OneOf: responses.NewContentItemVideoContentItemSum(responses.ContentItemVideo{
						Type:     responses.ContentItemVideoTypeInputVideo,
						VideoURL: "https://example.invalid/clip.mp4",
						Fps:      responses.NewOptFloat64(2.5),
					})},
					{OneOf: responses.NewContentItemAudioContentItemSum(responses.ContentItemAudio{
						Type:     responses.ContentItemAudioTypeInputAudio,
						AudioURL: responses.NewOptString("https://example.invalid/a.mp3"),
						ChunkingStrategy: responses.NewOptAudioChunkingStrategy(responses.AudioChunkingStrategy{
							Type:            responses.AudioChunkingStrategyTypeServerVad,
							PrefixPaddingMs: responses.NewOptInt64(300),
							Threshold:       responses.NewOptFloat64(0.5),
						}),
					})},
					{OneOf: responses.NewContentItemFileContentItemSum(responses.ContentItemFile{
						Type:     responses.ContentItemFileTypeInputFile,
						FileID:   responses.NewOptString("file-pdf-1"),
						Filename: responses.NewOptString("doc.pdf"),
					})},
				}),
			})},
			{OneOf: responses.NewItemToolSearchCallInputItemSum(responses.ItemToolSearchCall{
				Type:      responses.ItemToolSearchCallTypeToolSearchCall,
				ID:        responses.NewOptString("ts_1"),
				Status:    responses.NewOptItemStatus(responses.ItemStatusCompleted),
				Arguments: responses.ItemToolSearchCallArguments{"paths": jx.Raw(`["ns"]`)},
				Execution: responses.NewOptToolSearchExecution(responses.ToolSearchExecutionServer),
			})},
			{OneOf: responses.NewItemToolSearchOutputInputItemSum(responses.ItemToolSearchOutput{
				Type:      responses.ItemToolSearchOutputTypeToolSearchOutput,
				ID:        responses.NewOptString("ts_1"),
				Status:    responses.NewOptItemStatus(responses.ItemStatusCompleted),
				Execution: responses.NewOptToolSearchExecution(responses.ToolSearchExecutionServer),
				Tools: []responses.ToolSearchResultTool{{
					OneOf: responses.NewFunctionToolToolSearchResultToolSum(responses.FunctionTool{
						Type: responses.FunctionToolTypeFunction,
						Name: "lookup",
					}),
				}},
			})},
			{OneOf: responses.NewItemFunctionToolCallInputItemSum(responses.ItemFunctionToolCall{
				Type:      responses.ItemFunctionToolCallTypeFunctionCall,
				CallID:    responses.NewOptString("call_1"),
				Name:      responses.NewOptString("lookup"),
				Arguments: responses.NewOptString(`{"id":"1"}`),
				Status:    responses.NewOptItemStatus(responses.ItemStatusCompleted),
			})},
			{OneOf: responses.NewItemReasoningInputItemSum(responses.ItemReasoning{
				Type:   responses.ItemReasoningTypeReasoning,
				ID:     responses.NewOptNilString("rs_1"),
				Status: responses.NewOptNilItemStatus(responses.ItemStatusCompleted),
				Summary: responses.NewOptNilReasoningSummaryPartArray([]responses.ReasoningSummaryPart{{
					Type: responses.ReasoningSummaryPartTypeSummaryText,
					Text: responses.NewOptString("summary"),
				}}),
				Content: responses.NewOptNilOutputContentItemArray([]responses.OutputContentItem{{
					OneOf: responses.NewOutputContentItemReasoningTextOutputContentItemSum(responses.OutputContentItemReasoningText{
						Type: responses.OutputContentItemReasoningTextTypeReasoningText,
						Text: responses.NewOptString("raw cot"),
					}),
				}}),
			})},
		}),
	}

	wire, err := MarshalResponsesProtobuf(
		req,
		WithProtobufStop([]string{"END", "</done>"}),
		WithProtobufMetadata(map[string]string{"trace": "abc"}),
		WithProtobufPromptCacheOptions(ProtobufPromptCacheOptions{Mode: "implicit", TTL: "5m"}),
	)
	if err != nil {
		t.Fatalf("MarshalResponsesProtobuf failed: %v", err)
	}

	top := parseWireFields(t, wire)
	if got := string(fieldsByNum(top, 2)[0].bytesVal); got != "ep-full" {
		t.Fatalf("model = %q", got)
	}
	if got := fieldsByNum(top, 3)[0].varint; got != 2048 {
		t.Fatalf("max_output_tokens = %d", got)
	}
	if got := string(fieldsByNum(top, 4)[0].bytesVal); got != "resp_prev_99" {
		t.Fatalf("previous_response_id = %q", got)
	}
	if got := fieldsByNum(top, 6)[0].varint; got != 3 {
		t.Fatalf("service_tier = %d, want 3 (fast)", got)
	}
	if got := fieldsByNum(top, 7)[0].varint; got != 1 {
		t.Fatalf("store = %d, want 1", got)
	}
	if got := fieldsByNum(top, 8)[0].varint; got != 1 {
		t.Fatalf("stream = %d, want 1", got)
	}
	if len(fieldsByNum(top, 14)) != 1 || fieldsByNum(top, 16)[0].varint != 1800000000 {
		t.Fatalf("expected caching(14) and expire_at(16)")
	}
	if len(fieldsByNum(top, 21)) != 1 || len(fieldsByNum(top, 22)) != 1 {
		t.Fatalf("expected context_management(21) and session(22)")
	}
	if got := math.Float64frombits(fieldsByNum(top, 9)[0].fixed64); got != 0.3 {
		t.Fatalf("temperature = %v", got)
	}
	if got := len(fieldsByNum(top, 10)); got != 8 {
		t.Fatalf("tools count = %d, want 8", got)
	}
	if got := math.Float64frombits(fieldsByNum(top, 11)[0].fixed64); got != 0.85 {
		t.Fatalf("top_p = %v", got)
	}
	if got := string(fieldsByNum(top, 12)[0].bytesVal); got != "be concise" {
		t.Fatalf("instructions = %q", got)
	}
	if got := fieldsByNum(top, 13)[0].varint; got != 2 {
		t.Fatalf("include[0] = %d, want 2", got)
	}
	if len(fieldsByNum(top, 15)) != 1 || len(fieldsByNum(top, 17)) != 1 {
		t.Fatalf("expected text(15) and tool_choice(17)")
	}
	if got := fieldsByNum(top, 18)[0].varint; got != 1 {
		t.Fatalf("parallel_tool_calls = %d", got)
	}
	if got := fieldsByNum(top, 19)[0].varint; got != 4 {
		t.Fatalf("max_tool_calls = %d", got)
	}
	if got := string(fieldsByNum(top, 23)[0].bytesVal); got != "user-42" {
		t.Fatalf("prompt_cache_key = %q", got)
	}
	if got := string(fieldsByNum(top, 24)[0].bytesVal); got != "safe-1" {
		t.Fatalf("safety_identifier = %q", got)
	}
	if len(fieldsByNum(top, 26)) != 1 || len(fieldsByNum(top, 27)) != 1 {
		t.Fatalf("expected metadata(26) and prompt_cache_options(27)")
	}
	stops := fieldsByNum(top, 28)
	if len(stops) != 2 || string(stops[0].bytesVal) != "END" || string(stops[1].bytesVal) != "</done>" {
		t.Fatalf("stops = %+v", stops)
	}
	if len(wire) != cap(wire) {
		t.Fatalf("single-buffer pre-size mismatch: len(wire)=%d cap(wire)=%d", len(wire), cap(wire))
	}
}

func TestMarshalResponsesProtobufExactCapacity(t *testing.T) {
	pbReq, pbImages, dataURIReq, _ := makeBenchImageRequests(3, 64*1024)
	cases := []struct {
		name string
		req  *responses.ResponsesRequest
		opts []ProtobufRequestOption
	}{
		{name: "text_prompt_cache", req: makeBenchTextPromptCacheRequest()},
		{name: "multi_turn_fc", req: makeBenchMultiTurnFCRequest()},
		{name: "raw_image_bytes", req: pbReq, opts: []ProtobufRequestOption{WithProtobufInlineImages(pbImages)}},
		{name: "data_uri_image", req: dataURIReq},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			wire, err := MarshalResponsesProtobuf(tc.req, tc.opts...)
			if err != nil {
				t.Fatalf("MarshalResponsesProtobuf(%s): %v", tc.name, err)
			}
			if len(wire) != cap(wire) {
				t.Fatalf("%s: expected exact single-buffer capacity, got len=%d cap=%d", tc.name, len(wire), cap(wire))
			}
		})
	}
}

func TestMarshalResponsesProtobufWirePrimitives(t *testing.T) {
	t.Run("varint_boundaries_and_negative_int32_int64", func(t *testing.T) {
		int64Vals := []int64{0, 1, 127, 128, (1 << 14) - 1, 1 << 14, -1, math.MinInt64, math.MaxInt64}
		int32Vals := []int64{0, 1, 127, 128, -1, math.MinInt32, math.MaxInt32}
		for i, v64 := range int64Vals {
			v32 := int32Vals[i%len(int32Vals)]
			req := &responses.ResponsesRequest{
				Model:           "ep-wire",
				Input:           responses.NewStringResponsesInput("ok"),
				MaxOutputTokens: responses.NewOptInt64(v64),
				ExpireAt:        responses.NewOptInt64(-v64),
				Tools: []responses.Tool{{OneOf: responses.NewKnowledgeSearchToolToolSum(responses.KnowledgeSearchTool{
					Type:                responses.KnowledgeSearchToolTypeKnowledgeSearch,
					KnowledgeResourceID: "kb",
					MaxKeyword:          responses.NewOptInt64(v32),
				})}},
			}
			wire, err := MarshalResponsesProtobuf(req)
			if err != nil {
				t.Fatalf("v64=%d v32=%d: %v", v64, v32, err)
			}
			if len(wire) != cap(wire) {
				t.Fatalf("v64=%d v32=%d: len=%d cap=%d", v64, v32, len(wire), cap(wire))
			}
			top := parseWireFields(t, wire)
			maxOut := fieldsByNum(top, 3)
			if len(maxOut) != 1 || maxOut[0].varint != uint64(v64) {
				t.Fatalf("MaxOutputTokens=%d decoded as %+v", v64, maxOut)
			}
			exp := fieldsByNum(top, 16)
			if len(exp) != 1 || exp[0].varint != uint64(-v64) {
				t.Fatalf("ExpireAt=%d decoded as %+v", -v64, exp)
			}
			tools := fieldsByNum(top, 10)
			if len(tools) != 1 {
				t.Fatalf("expected 1 tool field (tag 10), got %+v", tools)
			}
			ksTool := fieldsByNum(parseWireFields(t, tools[0].bytesVal), 5)
			maxKw := fieldsByNum(parseWireFields(t, ksTool[0].bytesVal), 8)
			if len(maxKw) != 1 || maxKw[0].varint != uint64(int64(int32(v32))) {
				t.Fatalf("MaxKeyword=%d decoded as %+v (want %x)", v32, maxKw, uint64(int64(int32(v32))))
			}
		}
	})

	t.Run("sorted_map_and_empty_key_value_entries", func(t *testing.T) {
		req := &responses.ResponsesRequest{
			Model: "ep-wire",
			Input: responses.NewStringResponsesInput("ok"),
		}
		meta := map[string]string{
			"z":     "last",
			"a":     "first",
			"empty": "",
			"":      "blank-key",
		}
		wire, err := MarshalResponsesProtobuf(req, WithProtobufMetadata(meta))
		if err != nil {
			t.Fatalf("MarshalResponsesProtobuf: %v", err)
		}
		if len(wire) != cap(wire) {
			t.Fatalf("metadata map: len=%d cap=%d", len(wire), cap(wire))
		}
		entries := fieldsByNum(parseWireFields(t, wire), 26)
		if len(entries) != 4 {
			t.Fatalf("expected 4 metadata entries, got %d", len(entries))
		}
		type kv struct{ k, v string }
		want := []kv{{"", "blank-key"}, {"a", "first"}, {"empty", ""}, {"z", "last"}}
		for i, entry := range entries {
			sub := parseWireFields(t, entry.bytesVal)
			var gotK, gotV string
			if ks := fieldsByNum(sub, 1); len(ks) == 1 {
				gotK = string(ks[0].bytesVal)
			}
			if vs := fieldsByNum(sub, 2); len(vs) == 1 {
				gotV = string(vs[0].bytesVal)
			}
			if gotK != want[i].k || gotV != want[i].v {
				t.Fatalf("entry[%d] = (%q, %q), want (%q, %q)", i, gotK, gotV, want[i].k, want[i].v)
			}
		}
	})

	t.Run("video_fps_fixed32_wire_encoding", func(t *testing.T) {
		const wantFPS = 2.5
		req := &responses.ResponsesRequest{
			Model: "ep-wire",
			Input: responses.NewInputItemArrayResponsesInput([]responses.InputItem{
				{OneOf: responses.NewItemEasyMessageInputItemSum(responses.ItemEasyMessage{
					Role: responses.NewOptMessageRole(responses.MessageRoleUser),
					Content: responses.NewContentItemArrayMessageContent([]responses.ContentItem{
						{OneOf: responses.NewContentItemVideoContentItemSum(responses.ContentItemVideo{
							Type:     responses.ContentItemVideoTypeInputVideo,
							VideoURL: "https://example.invalid/clip.mp4",
							Fps:      responses.NewOptFloat64(wantFPS),
						})},
					}),
				})},
			}),
		}
		wire, err := MarshalResponsesProtobuf(req)
		if err != nil {
			t.Fatalf("MarshalResponsesProtobuf: %v", err)
		}
		if len(wire) != cap(wire) {
			t.Fatalf("video fps: len=%d cap=%d", len(wire), cap(wire))
		}
		top := parseWireFields(t, wire)
		inputMsg := parseWireFields(t, fieldsByNum(top, 1)[0].bytesVal)
		itemList := parseWireFields(t, fieldsByNum(inputMsg, 2)[0].bytesVal)
		item := parseWireFields(t, fieldsByNum(itemList, 1)[0].bytesVal)
		easyMsg := parseWireFields(t, fieldsByNum(item, 1)[0].bytesVal)
		msgContent := parseWireFields(t, fieldsByNum(easyMsg, 3)[0].bytesVal)
		contentList := parseWireFields(t, fieldsByNum(msgContent, 2)[0].bytesVal)
		contentItem := parseWireFields(t, fieldsByNum(contentList, 1)[0].bytesVal)
		videoMsg := parseWireFields(t, fieldsByNum(contentItem, 3)[0].bytesVal)
		fpsFields := fieldsByNum(videoMsg, 5)
		if len(fpsFields) != 1 || fpsFields[0].wireType != 5 {
			t.Fatalf("expected single fixed32 fps field (tag 5), got %+v", fpsFields)
		}
		if got := math.Float32frombits(fpsFields[0].fixed32); got != float32(wantFPS) {
			t.Fatalf("decoded fps = %v, want %v", got, float32(wantFPS))
		}
	})
}
