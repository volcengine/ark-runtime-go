// Copyright (c) 2026 ByteDance Ltd. and/or its affiliates.
// SPDX-License-Identifier: Apache-2.0

// Code NOT generated. The *_shim.go suffix preserves this file during model
// regeneration. This wrapper implements the Client pipeline's model.Response
// interface without changing the generated response type.
package audiogeneration

import "net/http"

// AudioGenerationResponseWithHeader exposes the generated response and the HTTP
// headers returned by the service.
type AudioGenerationResponseWithHeader struct {
	AudioGenerationResponse
	header http.Header
}

func (r *AudioGenerationResponseWithHeader) SetHeader(h http.Header) { r.header = h }
func (r *AudioGenerationResponseWithHeader) GetHeader() http.Header  { return r.header }
