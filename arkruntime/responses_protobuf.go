// Copyright (c) 2026 ByteDance Ltd. and/or its affiliates.
// SPDX-License-Identifier: Apache-2.0

package arkruntime

import (
	"errors"

	"github.com/volcengine/ark-runtime-go/arkruntime/model/responses"
)

const (
	// ContentTypeProtobuf is the canonical media type expected by Ark's
	// native Protobuf Responses ingress (`POST /api/v3/responses`).
	ContentTypeProtobuf = "application/protobuf"

	// ProtobufImageDetailOriginal selects native-resolution image encoding on
	// Protobuf Responses requests.
	ProtobufImageDetailOriginal = responses.ImageDetailOriginal
	// ProtobufServiceTierFast selects the fast service tier on Protobuf Responses requests.
	ProtobufServiceTierFast = responses.ServiceTierFast
	// ProtobufServiceTierFlex selects the flex service tier on Protobuf Responses requests.
	ProtobufServiceTierFlex = responses.ServiceTierFlex
)

// ProtobufInlineImages stores raw binary image payloads referenced by
// placeholder tokens placed in responses.ContentItemImage.ImageURL.
type ProtobufInlineImages = responses.ProtobufInlineImages

// NewProtobufInlineImages creates an empty inline binary image registry for a
// single Protobuf Responses request.
func NewProtobufInlineImages() *ProtobufInlineImages {
	return responses.NewProtobufInlineImages()
}

// ProtobufPromptCacheOptions configures implicit prompt-cache mode and TTL on
// Protobuf Responses requests.
type ProtobufPromptCacheOptions = responses.ProtobufPromptCacheOptions

// ProtobufRequestOption customizes Protobuf serialization for Responses requests.
type ProtobufRequestOption = responses.ProtobufMarshalOption

type protobufRequestConfig struct {
	opts []responses.ProtobufMarshalOption
}

// WithProtobufInlineImages attaches raw binary image payloads referenced via
// ProtobufInlineImages.Add / AddNamed placeholders in ContentItemImage.ImageURL.
func WithProtobufInlineImages(images *ProtobufInlineImages) ProtobufRequestOption {
	return responses.WithProtobufInlineImages(images)
}

// WithProtobufStop sets stop sequences (wire field ResponsesRequest.stop).
func WithProtobufStop(stop []string) ProtobufRequestOption {
	return responses.WithProtobufStop(stop)
}

// WithProtobufMetadata sets caller-owned metadata key/value pairs
// (wire field ResponsesRequest.metadata).
func WithProtobufMetadata(metadata map[string]string) ProtobufRequestOption {
	return responses.WithProtobufMetadata(metadata)
}

// WithProtobufPromptCacheOptions sets prompt_cache_options
// (wire field ResponsesRequest.prompt_cache_options).
func WithProtobufPromptCacheOptions(opts ProtobufPromptCacheOptions) ProtobufRequestOption {
	return responses.WithProtobufPromptCacheOptions(opts)
}

// WithProtobufRequest sends CreateResponses or CreateResponsesStream using
// Ark's native Protobuf wire format (`Content-Type: application/protobuf`).
//
// Inline images supplied via WithProtobufInlineImages (or
// data:image/...;base64,... URIs) are serialized directly into
// ContentItemImage.image_bytes without Base64 inflation on the wire.
func WithProtobufRequest(opts ...ProtobufRequestOption) requestOption {
	return func(args *requestOptions) {
		if args.protobufRequest == nil {
			args.protobufRequest = &protobufRequestConfig{}
		}
		for _, opt := range opts {
			if opt != nil {
				args.protobufRequest.opts = append(args.protobufRequest.opts, opt)
			}
		}
	}
}

// MarshalResponsesProtobuf encodes a ResponsesRequest into Ark's Protobuf wire
// format using the encoder auto-generated from ark-apis (`responses.oas_pb_gen.go`).
func MarshalResponsesProtobuf(req *responses.ResponsesRequest, opts ...ProtobufRequestOption) ([]byte, error) {
	if req == nil {
		return nil, errors.New("protobuf responses request must not be nil")
	}
	return req.MarshalProtobuf(opts...)
}

func marshalResponsesProtobuf(req *responses.ResponsesRequest, cfg *protobufRequestConfig) ([]byte, error) {
	if cfg == nil {
		return MarshalResponsesProtobuf(req)
	}
	return MarshalResponsesProtobuf(req, cfg.opts...)
}
