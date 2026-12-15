// Copyright (c) 2026 ByteDance Ltd. and/or its affiliates.
// SPDX-License-Identifier: Apache-2.0

// Protobuf prompt_cache_key example: runs two consecutive turns with the same
// PromptCacheKey over Protobuf to reuse prompt-cache session affinity (round 1
// synchronous CreateResponses, round 2 streaming CreateResponsesStream) and
// reports cached token usage.
//
// Run from examples/:
//
//	ARK_API_KEY=... ARK_MODEL=doubao-seed-2-1-pro-260628 go run ./volc/responses/protobuf_prompt_cache
package main

import (
	"context"
	"fmt"
	"io"
	"os"
	"strings"

	"github.com/volcengine/ark-runtime-go/arkruntime"
	"github.com/volcengine/ark-runtime-go/arkruntime/model/responses"
)

const defaultModel = "doubao-seed-2-1-pro-260628"

func main() {
	client := newClient()
	ctx := context.Background()

	cacheKey := "pb-prompt-cache-session-001"
	systemPrompt := strings.Repeat(
		"You are an Ark infrastructure specialist helping engineers analyze Responses API transport protocols. ",
		40,
	)

	systemMsg := responses.ItemEasyMessage{
		Role:    responses.NewOptMessageRole(responses.MessageRoleSystem),
		Content: responses.NewStringMessageContent(systemPrompt),
	}
	turn1User := responses.ItemEasyMessage{
		Role:    responses.NewOptMessageRole(responses.MessageRoleUser),
		Content: responses.NewStringMessageContent("用一句话总结 Protobuf 相比 JSON 的核心优势。"),
	}

	pbOpt := arkruntime.WithProtobufRequest(
		arkruntime.WithProtobufPromptCacheOptions(arkruntime.ProtobufPromptCacheOptions{
			Mode: "implicit",
		}),
	)

	fmt.Println("----- round 1 (sync Protobuf, warming prompt cache) -----")
	resp1, err := client.CreateResponses(ctx, &responses.ResponsesRequest{
		Model:          resolveModel(),
		Store:          responses.NewOptBool(false),
		PromptCacheKey: responses.NewOptString(cacheKey),
		Input: responses.NewInputItemArrayResponsesInput([]responses.InputItem{
			{OneOf: responses.NewItemEasyMessageInputItemSum(systemMsg)},
			{OneOf: responses.NewItemEasyMessageInputItemSum(turn1User)},
		}),
	}, pbOpt)
	if err != nil {
		fmt.Printf("round 1 error: %v\n", err)
		os.Exit(1)
	}

	assistantReply := extractAssistantText(&resp1.Response)
	fmt.Printf("reply: %s\n", assistantReply)
	if u, ok := resp1.Usage.Get(); ok {
		fmt.Printf("[round 1 usage] input=%d cached=%d output=%d\n",
			u.InputTokens, cachedTokens(u), u.OutputTokens)
	}

	fmt.Println("\n----- round 2 (streaming Protobuf, reusing prompt_cache_key) -----")
	req2 := &responses.ResponsesRequest{
		Model:          resolveModel(),
		Store:          responses.NewOptBool(false),
		PromptCacheKey: responses.NewOptString(cacheKey),
		Input: responses.NewInputItemArrayResponsesInput([]responses.InputItem{
			{OneOf: responses.NewItemEasyMessageInputItemSum(systemMsg)},
			{OneOf: responses.NewItemEasyMessageInputItemSum(turn1User)},
			{OneOf: responses.NewItemEasyMessageInputItemSum(responses.ItemEasyMessage{
				Role:    responses.NewOptMessageRole(responses.MessageRoleAssistant),
				Content: responses.NewStringMessageContent(assistantReply),
			})},
			{OneOf: responses.NewItemEasyMessageInputItemSum(responses.ItemEasyMessage{
				Role:    responses.NewOptMessageRole(responses.MessageRoleUser),
				Content: responses.NewStringMessageContent("再给一个在多图场景下最直接的收益。"),
			})},
		}),
	}

	stream, err := client.CreateResponsesStream(ctx, req2, pbOpt)
	if err != nil {
		fmt.Printf("round 2 stream error: %v\n", err)
		os.Exit(1)
	}
	defer func() { _ = stream.Close() }()
	for {
		event, err := stream.Recv()
		if err == io.EOF {
			break
		}
		if err != nil {
			fmt.Printf("round 2 recv error: %v\n", err)
			os.Exit(1)
		}
		switch event.OneOf.Type {
		case responses.ResponseReasoningSummaryTextDeltaEventResponseStreamEventSum:
			fmt.Print(event.OneOf.ResponseReasoningSummaryTextDeltaEvent.Delta.Or(""))
		case responses.ResponseTextDeltaEventResponseStreamEventSum:
			fmt.Print(event.OneOf.ResponseTextDeltaEvent.Delta.Or(""))
		case responses.ResponseCompletedEventResponseStreamEventSum:
			if u, ok := event.OneOf.ResponseCompletedEvent.Response.Usage.Get(); ok {
				fmt.Printf("\n[round 2 usage] input=%d cached=%d output=%d\n",
					u.InputTokens, cachedTokens(u), u.OutputTokens)
			}
		}
	}
	fmt.Println()
}

func cachedTokens(u responses.ResponseUsage) int64 {
	if details, ok := u.InputTokensDetails.Get(); ok {
		return details.CachedTokens.Or(0)
	}
	return 0
}

func newClient() *arkruntime.Client {
	var opts []arkruntime.ConfigOption
	if baseURL := os.Getenv("ARK_BASE_URL"); baseURL != "" {
		opts = append(opts, arkruntime.WithBaseUrl(baseURL))
	}
	return arkruntime.NewVolcClientWithApiKey(os.Getenv("ARK_API_KEY"), opts...)
}

func resolveModel() string {
	if m := os.Getenv("ARK_MODEL"); m != "" {
		return m
	}
	return defaultModel
}

func extractAssistantText(resp *responses.Response) string {
	if resp == nil {
		return ""
	}
	var parts []string
	for _, item := range resp.Output {
		msg, ok := item.OneOf.GetItemOutputMessage()
		if !ok {
			continue
		}
		for _, c := range msg.Content {
			if txt, ok := c.OneOf.GetOutputContentItemText(); ok {
				if v, set := txt.Text.Get(); set {
					parts = append(parts, v)
				}
			}
		}
	}
	return strings.Join(parts, "")
}
