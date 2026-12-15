// Copyright (c) 2026 ByteDance Ltd. and/or its affiliates.
// SPDX-License-Identifier: Apache-2.0

package arkruntime

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/go-faster/jx"

	"github.com/volcengine/ark-runtime-go/arkruntime/model/responses"
)

const benchPNGDataURIPrefix = "data:image/png;base64,"

func makeSyntheticPNGPayload(totalBytes int) []byte {
	// Valid PNG magic header followed by deterministic pseudo-random bytes
	// matching realistic compressed image entropy (non-zero, non-repeating).
	header := []byte{0x89, 'P', 'N', 'G', '\r', '\n', 0x1a, '\n'}
	buf := make([]byte, totalBytes)
	copy(buf, header)
	var x uint32 = 0x9e3779b9
	for i := len(header); i < len(buf); i++ {
		x ^= x << 13
		x ^= x >> 17
		x ^= x << 5
		buf[i] = byte(x)
	}
	return buf
}

func makeBenchTextPromptCacheRequest() *responses.ResponsesRequest {
	return &responses.ResponsesRequest{
		Model:          "doubao-seed-2-1-pro-260628",
		Stream:         responses.NewOptBool(true),
		Store:          responses.NewOptBool(false),
		PromptCacheKey: responses.NewOptString("session-cache-key-001"),
		Instructions:   responses.NewOptString("You are a helpful multimodal assistant."),
		Input: responses.NewInputItemArrayResponsesInput([]responses.InputItem{
			{
				OneOf: responses.NewItemEasyMessageInputItemSum(responses.ItemEasyMessage{
					Role:    responses.NewOptMessageRole(responses.MessageRoleUser),
					Content: responses.NewStringMessageContent("Summarize the key tradeoffs of Protobuf vs JSON over HTTP."),
				}),
			},
		}),
	}
}

func makeBenchMultiTurnFCRequest() *responses.ResponsesRequest {
	tools := make([]responses.Tool, 5)
	for i := range tools {
		tools[i] = responses.Tool{
			OneOf: responses.NewFunctionToolToolSum(responses.FunctionTool{
				Type:        responses.FunctionToolTypeFunction,
				Name:        fmt.Sprintf("tool_%d", i),
				Description: responses.NewOptString("Execute structured query against internal index"),
				Parameters: responses.NewOptFunctionToolParameters(responses.FunctionToolParameters{
					"type": jx.Raw(`"object"`),
					"properties": jx.Raw(`{
						"query": {"type": "string", "description": "search query"},
						"top_k": {"type": "integer", "description": "max results"},
						"filters": {"type": "object", "properties": {"region": {"type": "string"}}}
					}`),
					"required": jx.Raw(`["query"]`),
				}),
			}),
		}
	}

	items := make([]responses.InputItem, 0, 22)
	items = append(items, responses.InputItem{
		OneOf: responses.NewItemEasyMessageInputItemSum(responses.ItemEasyMessage{
			Role:    responses.NewOptMessageRole(responses.MessageRoleSystem),
			Content: responses.NewStringMessageContent(strings.Repeat("System policy rule and formatting guideline. ", 20)),
		}),
	})
	for turn := 0; turn < 5; turn++ {
		callID := fmt.Sprintf("call_%d", turn)
		items = append(items,
			responses.InputItem{
				OneOf: responses.NewItemEasyMessageInputItemSum(responses.ItemEasyMessage{
					Role:    responses.NewOptMessageRole(responses.MessageRoleUser),
					Content: responses.NewStringMessageContent(fmt.Sprintf("Turn %d user question about cluster metrics and latency percentiles.", turn)),
				}),
			},
			responses.InputItem{
				OneOf: responses.NewItemFunctionToolCallInputItemSum(responses.ItemFunctionToolCall{
					Type:      responses.ItemFunctionToolCallTypeFunctionCall,
					CallID:    responses.NewOptString(callID),
					Name:      responses.NewOptString("tool_0"),
					Arguments: responses.NewOptString(fmt.Sprintf(`{"query":"latency turn %d","top_k":10,"filters":{"region":"cn-beijing"}}`, turn)),
				}),
			},
			responses.InputItem{
				OneOf: responses.NewItemFunctionToolCallOutputInputItemSum(responses.ItemFunctionToolCallOutput{
					Type:   responses.ItemFunctionToolCallOutputTypeFunctionCallOutput,
					CallID: responses.NewOptString(callID),
					Output: responses.NewOptMessageContent(responses.NewStringMessageContent(fmt.Sprintf(`{"p50_ms":12.4,"p99_ms":48.2,"turn":%d}`, turn))),
				}),
			},
			responses.InputItem{
				OneOf: responses.NewItemEasyMessageInputItemSum(responses.ItemEasyMessage{
					Role:    responses.NewOptMessageRole(responses.MessageRoleAssistant),
					Content: responses.NewStringMessageContent(fmt.Sprintf("Turn %d summary: p50=12.4ms, p99=48.2ms within SLO.", turn)),
				}),
			},
		)
	}

	return &responses.ResponsesRequest{
		Model:             "doubao-seed-2-1-pro-260628",
		Stream:            responses.NewOptBool(true),
		Store:             responses.NewOptBool(false),
		PromptCacheKey:    responses.NewOptString("fc-agent-session-42"),
		ParallelToolCalls: responses.NewOptBool(true),
		Thinking:          responses.NewOptThinking(responses.Thinking{Type: responses.NewOptThinkingMode(responses.ThinkingModeEnabled)}),
		Reasoning:         responses.NewOptReasoning(responses.Reasoning{Effort: responses.NewOptReasoningEffort(responses.ReasoningEffortMedium)}),
		Tools:             tools,
		Input:             responses.NewInputItemArrayResponsesInput(items),
	}
}

func makeBenchImageRequests(numImages, bytesPerImage int) (
	pbReq *responses.ResponsesRequest,
	pbImages *ProtobufInlineImages,
	dataURIReq *responses.ResponsesRequest,
	rawImages [][]byte,
) {
	rawImages = make([][]byte, numImages)
	pbImages = NewProtobufInlineImages()
	pbParts := make([]responses.ContentItem, 0, numImages+1)
	jsonParts := make([]responses.ContentItem, 0, numImages+1)

	textPart := responses.ContentItem{
		OneOf: responses.NewContentItemTextContentItemSum(responses.ContentItemText{
			Type: responses.ContentItemTextTypeInputText,
			Text: "Inspect all attached frames and identify anomalies.",
		}),
	}
	pbParts = append(pbParts, textPart)
	jsonParts = append(jsonParts, textPart)

	for i := 0; i < numImages; i++ {
		raw := makeSyntheticPNGPayload(bytesPerImage)
		rawImages[i] = raw
		ref := pbImages.Add(raw)
		dataURI := benchPNGDataURIPrefix + base64.StdEncoding.EncodeToString(raw)

		pbParts = append(pbParts, responses.ContentItem{
			OneOf: responses.NewContentItemImageContentItemSum(responses.ContentItemImage{
				Type:     responses.ContentItemImageTypeInputImage,
				ImageURL: responses.NewOptString(ref),
				Detail:   responses.NewOptImageDetail(responses.ImageDetailHigh),
			}),
		})
		jsonParts = append(jsonParts, responses.ContentItem{
			OneOf: responses.NewContentItemImageContentItemSum(responses.ContentItemImage{
				Type:     responses.ContentItemImageTypeInputImage,
				ImageURL: responses.NewOptString(dataURI),
				Detail:   responses.NewOptImageDetail(responses.ImageDetailHigh),
			}),
		})
	}

	pbReq = &responses.ResponsesRequest{
		Model:          "doubao-seed-2-1-pro-260628",
		Stream:         responses.NewOptBool(true),
		Store:          responses.NewOptBool(false),
		PromptCacheKey: responses.NewOptString("vision-session-001"),
		Input: responses.NewInputItemArrayResponsesInput([]responses.InputItem{
			{
				OneOf: responses.NewItemEasyMessageInputItemSum(responses.ItemEasyMessage{
					Role:    responses.NewOptMessageRole(responses.MessageRoleUser),
					Content: responses.NewContentItemArrayMessageContent(pbParts),
				}),
			},
		}),
	}
	dataURIReq = &responses.ResponsesRequest{
		Model:          "doubao-seed-2-1-pro-260628",
		Stream:         responses.NewOptBool(true),
		Store:          responses.NewOptBool(false),
		PromptCacheKey: responses.NewOptString("vision-session-001"),
		Input: responses.NewInputItemArrayResponsesInput([]responses.InputItem{
			{
				OneOf: responses.NewItemEasyMessageInputItemSum(responses.ItemEasyMessage{
					Role:    responses.NewOptMessageRole(responses.MessageRoleUser),
					Content: responses.NewContentItemArrayMessageContent(jsonParts),
				}),
			},
		}),
	}
	return pbReq, pbImages, dataURIReq, rawImages
}

var benchSinkBytes []byte

func BenchmarkResponsesMarshal_TextPromptCache(b *testing.B) {
	req := makeBenchTextPromptCacheRequest()
	b.Run("JSON", func(b *testing.B) {
		b.ReportAllocs()
		var lastLen int
		for i := 0; i < b.N; i++ {
			out, err := json.Marshal(req)
			if err != nil {
				b.Fatal(err)
			}
			benchSinkBytes = out
			lastLen = len(out)
		}
		b.ReportMetric(float64(lastLen), "wire_bytes")
	})
	b.Run("Protobuf", func(b *testing.B) {
		b.ReportAllocs()
		var lastLen int
		for i := 0; i < b.N; i++ {
			out, err := MarshalResponsesProtobuf(req)
			if err != nil {
				b.Fatal(err)
			}
			benchSinkBytes = out
			lastLen = len(out)
		}
		b.ReportMetric(float64(lastLen), "wire_bytes")
	})
}

func BenchmarkResponsesMarshal_MultiTurnFunctionCall(b *testing.B) {
	req := makeBenchMultiTurnFCRequest()
	b.Run("JSON", func(b *testing.B) {
		b.ReportAllocs()
		var lastLen int
		for i := 0; i < b.N; i++ {
			out, err := json.Marshal(req)
			if err != nil {
				b.Fatal(err)
			}
			benchSinkBytes = out
			lastLen = len(out)
		}
		b.ReportMetric(float64(lastLen), "wire_bytes")
	})
	b.Run("Protobuf", func(b *testing.B) {
		b.ReportAllocs()
		var lastLen int
		for i := 0; i < b.N; i++ {
			out, err := MarshalResponsesProtobuf(req)
			if err != nil {
				b.Fatal(err)
			}
			benchSinkBytes = out
			lastLen = len(out)
		}
		b.ReportMetric(float64(lastLen), "wire_bytes")
	})
}

func BenchmarkResponsesMarshal_Images(b *testing.B) {
	cases := []struct {
		name      string
		numImages int
		imageSize int
	}{
		{name: "1x1MiB", numImages: 1, imageSize: 1 << 20},
		{name: "5x2MiB", numImages: 5, imageSize: 2 << 20},
	}

	for _, tc := range cases {
		pbReq, pbImages, dataURIReq, rawImages := makeBenchImageRequests(tc.numImages, tc.imageSize)

		// Realistic JSON baseline when caller starts from raw image bytes
		// (must base64-encode into data URI + json.Marshal).
		b.Run(tc.name+"/JSON_FromRawBytes", func(b *testing.B) {
			b.ReportAllocs()
			var lastLen int
			for i := 0; i < b.N; i++ {
				parts := make([]responses.ContentItem, 0, tc.numImages+1)
				parts = append(parts, responses.ContentItem{
					OneOf: responses.NewContentItemTextContentItemSum(responses.ContentItemText{
						Type: responses.ContentItemTextTypeInputText,
						Text: "Inspect all attached frames and identify anomalies.",
					}),
				})
				for _, raw := range rawImages {
					parts = append(parts, responses.ContentItem{
						OneOf: responses.NewContentItemImageContentItemSum(responses.ContentItemImage{
							Type:     responses.ContentItemImageTypeInputImage,
							ImageURL: responses.NewOptString(benchPNGDataURIPrefix + base64.StdEncoding.EncodeToString(raw)),
							Detail:   responses.NewOptImageDetail(responses.ImageDetailHigh),
						}),
					})
				}
				req := &responses.ResponsesRequest{
					Model:          "doubao-seed-2-1-pro-260628",
					Stream:         responses.NewOptBool(true),
					Store:          responses.NewOptBool(false),
					PromptCacheKey: responses.NewOptString("vision-session-001"),
					Input: responses.NewInputItemArrayResponsesInput([]responses.InputItem{
						{
							OneOf: responses.NewItemEasyMessageInputItemSum(responses.ItemEasyMessage{
								Role:    responses.NewOptMessageRole(responses.MessageRoleUser),
								Content: responses.NewContentItemArrayMessageContent(parts),
							}),
						},
					}),
				}
				out, err := json.Marshal(req)
				if err != nil {
					b.Fatal(err)
				}
				benchSinkBytes = out
				lastLen = len(out)
			}
			b.ReportMetric(float64(lastLen), "wire_bytes")
		})

		// JSON when caller already holds pre-encoded Base64 data URIs.
		b.Run(tc.name+"/JSON_PreEncodedDataURI", func(b *testing.B) {
			b.ReportAllocs()
			var lastLen int
			for i := 0; i < b.N; i++ {
				out, err := json.Marshal(dataURIReq)
				if err != nil {
					b.Fatal(err)
				}
				benchSinkBytes = out
				lastLen = len(out)
			}
			b.ReportMetric(float64(lastLen), "wire_bytes")
		})

		// Protobuf with native raw image_bytes via ProtobufInlineImages.
		b.Run(tc.name+"/Protobuf_RawBytes", func(b *testing.B) {
			b.ReportAllocs()
			var lastLen int
			for i := 0; i < b.N; i++ {
				out, err := MarshalResponsesProtobuf(pbReq, WithProtobufInlineImages(pbImages))
				if err != nil {
					b.Fatal(err)
				}
				benchSinkBytes = out
				lastLen = len(out)
			}
			b.ReportMetric(float64(lastLen), "wire_bytes")
		})

		// Protobuf auto-decoding pre-encoded Base64 data URIs into image_bytes.
		b.Run(tc.name+"/Protobuf_FromDataURI", func(b *testing.B) {
			b.ReportAllocs()
			var lastLen int
			for i := 0; i < b.N; i++ {
				out, err := MarshalResponsesProtobuf(dataURIReq)
				if err != nil {
					b.Fatal(err)
				}
				benchSinkBytes = out
				lastLen = len(out)
			}
			b.ReportMetric(float64(lastLen), "wire_bytes")
		})
	}
}

func BenchmarkResponsesHTTP_5x2MiBImages(b *testing.B) {
	const respJSON = `{"id":"resp_bench","object":"response","created_at":1700000000,"model":"doubao-seed-2-1-pro-260628","status":"completed","output":[]}`
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_, _ = io.Copy(io.Discard, r.Body)
		_ = r.Body.Close()
		w.Header().Set("Content-Type", "application/json")
		_, _ = io.WriteString(w, respJSON)
	}))
	defer srv.Close()

	client := NewClientWithApiKey("bench-api-key", WithBaseUrl(srv.URL))
	pbReq, pbImages, dataURIReq, _ := makeBenchImageRequests(5, 2<<20)
	pbReq.Stream = responses.NewOptBool(false)
	dataURIReq.Stream = responses.NewOptBool(false)
	ctx := context.Background()

	b.Run("JSON_PreEncodedDataURI", func(b *testing.B) {
		b.ReportAllocs()
		for i := 0; i < b.N; i++ {
			if _, err := client.CreateResponses(ctx, dataURIReq); err != nil {
				b.Fatal(err)
			}
		}
	})

	b.Run("Protobuf_RawBytes", func(b *testing.B) {
		b.ReportAllocs()
		for i := 0; i < b.N; i++ {
			if _, err := client.CreateResponses(ctx, pbReq, WithProtobufRequest(WithProtobufInlineImages(pbImages))); err != nil {
				b.Fatal(err)
			}
		}
	})
}
