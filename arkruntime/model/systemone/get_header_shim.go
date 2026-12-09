// Copyright (c) 2026 ByteDance Ltd. and/or its affiliates.
// SPDX-License-Identifier: Apache-2.0

package systemone

import "net/http"

// SystemOneResponseWithHeader retains response headers alongside the generated body.
// The _shim.go suffix preserves this adapter across model regeneration.
type SystemOneResponseWithHeader struct {
	SystemOneResponse
	header http.Header
}

func (r *SystemOneResponseWithHeader) SetHeader(h http.Header) { r.header = h }
func (r *SystemOneResponseWithHeader) GetHeader() http.Header  { return r.header }
