// Copyright (c) 2026 ByteDance Ltd. and/or its affiliates.
// SPDX-License-Identifier: Apache-2.0

// Protobuf function-calling example: registers a `sum(a, b)` tool, sends a
// Protobuf Responses request, executes the tool locally when emitted, and
// replays the tool call + tool output over Protobuf in round 2.
//
// Run from examples/:
//
//	ARK_API_KEY=... ARK_MODEL=doubao-seed-2-1-pro-260628 go run ./volc/responses/protobuf_function_call
package main

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"os"
	"strings"

	"github.com/go-faster/jx"

	"github.com/volcengine/ark-runtime-go/arkruntime"
	"github.com/volcengine/ark-runtime-go/arkruntime/model/responses"
)

const defaultModel = "doubao-seed-2-1-pro-260628"

func main() {
	client := newClient()
	ctx := context.Background()

	sumTool := responses.Tool{
		OneOf: responses.NewFunctionToolToolSum(responses.FunctionTool{
			Type:        responses.FunctionToolTypeFunction,
			Name:        "sum",
			Description: responses.NewOptString("add two integers and return the sum"),
			Parameters: responses.NewOptFunctionToolParameters(responses.FunctionToolParameters{
				"type": jx.Raw(`"object"`),
				"properties": jx.Raw(`{
					"a": {"type": "integer", "description": "first addend"},
					"b": {"type": "integer", "description": "second addend"}
				}`),
				"required": jx.Raw(`["a", "b"]`),
			}),
		}),
	}

	userMsg := responses.ItemEasyMessage{
		Role: responses.NewOptMessageRole(responses.MessageRoleUser),
		Content: responses.NewContentItemArrayMessageContent([]responses.ContentItem{
			{
				OneOf: responses.NewContentItemTextContentItemSum(responses.ContentItemText{
					Type: responses.ContentItemTextTypeInputText,
					Text: "请用 sum 工具帮我计算 17 + 25 等于多少",
				}),
			},
		}),
	}

	req := &responses.ResponsesRequest{
		Model:          resolveModel(),
		Store:          responses.NewOptBool(false),
		PromptCacheKey: responses.NewOptString("pb-function-call-demo"),
		Tools:          []responses.Tool{sumTool},
		Input: responses.NewInputItemArrayResponsesInput([]responses.InputItem{
			{OneOf: responses.NewItemEasyMessageInputItemSum(userMsg)},
		}),
	}

	fmt.Println("----- round 1 (Protobuf): model decides to call the tool -----")
	toolCall, err := streamUntilToolCall(ctx, client, req)
	if err != nil {
		fmt.Printf("round 1 stream error: %v\n", err)
		os.Exit(1)
	}
	if toolCall == nil {
		fmt.Println("model returned a plain-text answer; tool was not invoked")
		return
	}

	args := toolCall.Arguments.Or("")
	callID := toolCall.CallID.Or("")
	fmt.Printf("\n[tool call] name=%s call_id=%s arguments=%s\n",
		toolCall.Name.Or(""), callID, args)

	result, err := executeSum(args)
	if err != nil {
		fmt.Printf("local sum() error: %v\n", err)
		os.Exit(1)
	}
	fmt.Printf("[tool result] sum=%s\n", result)

	toolOutput := responses.ItemFunctionToolCallOutput{
		Type:   responses.ItemFunctionToolCallOutputTypeFunctionCallOutput,
		CallID: responses.NewOptString(callID),
		Output: responses.NewOptMessageContent(responses.NewStringMessageContent(result)),
	}

	req.Input = responses.NewInputItemArrayResponsesInput([]responses.InputItem{
		{OneOf: responses.NewItemEasyMessageInputItemSum(userMsg)},
		{OneOf: responses.NewItemFunctionToolCallInputItemSum(*toolCall)},
		{OneOf: responses.NewItemFunctionToolCallOutputInputItemSum(toolOutput)},
	})

	fmt.Println("\n----- round 2 (Protobuf): model produces final answer -----")
	if err := streamFinalAnswer(ctx, client, req); err != nil {
		fmt.Printf("round 2 stream error: %v\n", err)
		os.Exit(1)
	}
	fmt.Println()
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

func streamUntilToolCall(
	ctx context.Context,
	client *arkruntime.Client,
	req *responses.ResponsesRequest,
) (*responses.ItemFunctionToolCall, error) {
	stream, err := client.CreateResponsesStream(ctx, req, arkruntime.WithProtobufRequest())
	if err != nil {
		return nil, err
	}
	defer func() { _ = stream.Close() }()
	for {
		event, err := stream.Recv()
		if err == io.EOF {
			return nil, nil
		}
		if err != nil {
			return nil, err
		}
		switch event.OneOf.Type {
		case responses.ResponseReasoningSummaryTextDeltaEventResponseStreamEventSum:
			fmt.Print(event.OneOf.ResponseReasoningSummaryTextDeltaEvent.Delta.Or(""))
		case responses.ResponseTextDeltaEventResponseStreamEventSum:
			fmt.Print(event.OneOf.ResponseTextDeltaEvent.Delta.Or(""))
		case responses.ResponseOutputItemDoneEventResponseStreamEventSum:
			item := event.OneOf.ResponseOutputItemDoneEvent.Item
			if call, ok := item.OneOf.GetItemFunctionToolCall(); ok {
				return &call, nil
			}
		}
	}
}

func streamFinalAnswer(
	ctx context.Context,
	client *arkruntime.Client,
	req *responses.ResponsesRequest,
) error {
	stream, err := client.CreateResponsesStream(ctx, req, arkruntime.WithProtobufRequest())
	if err != nil {
		return err
	}
	defer func() { _ = stream.Close() }()
	for {
		event, err := stream.Recv()
		if err == io.EOF {
			return nil
		}
		if err != nil {
			return err
		}
		switch event.OneOf.Type {
		case responses.ResponseReasoningSummaryTextDeltaEventResponseStreamEventSum:
			fmt.Print(event.OneOf.ResponseReasoningSummaryTextDeltaEvent.Delta.Or(""))
		case responses.ResponseTextDeltaEventResponseStreamEventSum:
			fmt.Print(event.OneOf.ResponseTextDeltaEvent.Delta.Or(""))
		case responses.ResponseTextDoneEventResponseStreamEventSum:
			fmt.Printf("\n[final text] %s\n", event.OneOf.ResponseTextDoneEvent.Text.Or(""))
		}
	}
}

func executeSum(rawArgs string) (string, error) {
	var in struct {
		A int `json:"a"`
		B int `json:"b"`
	}
	if err := json.Unmarshal([]byte(strings.TrimSpace(rawArgs)), &in); err != nil {
		return "", fmt.Errorf("parse arguments %q: %w", rawArgs, err)
	}
	return fmt.Sprintf("%d", in.A+in.B), nil
}
