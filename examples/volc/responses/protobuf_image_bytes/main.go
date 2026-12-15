// Copyright (c) 2026 ByteDance Ltd. and/or its affiliates.
// SPDX-License-Identifier: Apache-2.0

// Protobuf image_bytes example: sends raw binary image bytes directly inside
// ContentItemImage.image_bytes using Content-Type: application/protobuf,
// avoiding Base64 payload inflation and encoding/decoding CPU overhead.
//
// Run from examples/:
//
//	ARK_API_KEY=... ARK_MODEL=doubao-seed-2-1-pro-260628 go run ./volc/responses/protobuf_image_bytes
//	ARK_API_KEY=... ARK_MODEL=... go run ./volc/responses/protobuf_image_bytes -image /path/to/photo.png
package main

import (
	"bytes"
	"context"
	"flag"
	"fmt"
	"image"
	"image/color"
	"image/png"
	"io"
	"os"

	"github.com/volcengine/ark-runtime-go/arkruntime"
	"github.com/volcengine/ark-runtime-go/arkruntime/model/responses"
)

const defaultModel = "doubao-seed-2-1-pro-260628"

func main() {
	imagePath := flag.String("image", "", "optional path to a local PNG/JPEG/WebP/GIF image; defaults to a generated PNG")
	flag.Parse()

	rawImage, err := loadOrGeneratePNG(*imagePath)
	if err != nil {
		fmt.Printf("load image error: %v\n", err)
		os.Exit(1)
	}

	client := newClient()
	ctx := context.Background()

	// Register raw image bytes so the Protobuf encoder writes them directly
	// into ContentItemImage.image_bytes without Base64 inflation.
	inlineImages := arkruntime.NewProtobufInlineImages()
	imgRef := inlineImages.Add(rawImage)

	req := &responses.ResponsesRequest{
		Model:          resolveModel(),
		Store:          responses.NewOptBool(false),
		PromptCacheKey: responses.NewOptString("pb-image-bytes-demo"),
		Input: responses.NewInputItemArrayResponsesInput([]responses.InputItem{
			{
				OneOf: responses.NewItemEasyMessageInputItemSum(responses.ItemEasyMessage{
					Role: responses.NewOptMessageRole(responses.MessageRoleUser),
					Content: responses.NewContentItemArrayMessageContent([]responses.ContentItem{
						{
							OneOf: responses.NewContentItemTextContentItemSum(responses.ContentItemText{
								Type: responses.ContentItemTextTypeInputText,
								Text: "请用一句话描述这张图片的颜色与内容。",
							}),
						},
						{
							OneOf: responses.NewContentItemImageContentItemSum(responses.ContentItemImage{
								Type:     responses.ContentItemImageTypeInputImage,
								ImageURL: responses.NewOptString(imgRef),
								Detail:   responses.NewOptImageDetail(responses.ImageDetailHigh),
							}),
						},
					}),
				}),
			},
		}),
	}

	fmt.Printf("sending Protobuf Responses request with %d raw image bytes (no Base64)\n", len(rawImage))
	stream, err := client.CreateResponsesStream(
		ctx,
		req,
		arkruntime.WithProtobufRequest(arkruntime.WithProtobufInlineImages(inlineImages)),
	)
	if err != nil {
		fmt.Printf("stream error: %v\n", err)
		os.Exit(1)
	}
	defer func() { _ = stream.Close() }()

	for {
		event, err := stream.Recv()
		if err == io.EOF {
			break
		}
		if err != nil {
			fmt.Printf("recv error: %v\n", err)
			os.Exit(1)
		}
		switch event.OneOf.Type {
		case responses.ResponseReasoningSummaryTextDeltaEventResponseStreamEventSum:
			fmt.Print(event.OneOf.ResponseReasoningSummaryTextDeltaEvent.Delta.Or(""))
		case responses.ResponseTextDeltaEventResponseStreamEventSum:
			fmt.Print(event.OneOf.ResponseTextDeltaEvent.Delta.Or(""))
		case responses.ResponseCompletedEventResponseStreamEventSum:
			resp := event.OneOf.ResponseCompletedEvent.Response
			if u, ok := resp.Usage.Get(); ok {
				var cached int64
				if details, ok := u.InputTokensDetails.Get(); ok {
					cached = details.CachedTokens.Or(0)
				}
				fmt.Printf("\n[usage] input=%d cached=%d output=%d\n",
					u.InputTokens, cached, u.OutputTokens)
			}
		}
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

func loadOrGeneratePNG(path string) ([]byte, error) {
	if path != "" {
		return os.ReadFile(path)
	}
	// Generate a valid 64x64 solid-blue PNG in memory so the example runs with no external files.
	img := image.NewRGBA(image.Rect(0, 0, 64, 64))
	blue := color.RGBA{R: 30, G: 120, B: 240, A: 255}
	for y := 0; y < 64; y++ {
		for x := 0; x < 64; x++ {
			img.SetRGBA(x, y, blue)
		}
	}
	var buf bytes.Buffer
	if err := png.Encode(&buf, img); err != nil {
		return nil, err
	}
	return buf.Bytes(), nil
}
