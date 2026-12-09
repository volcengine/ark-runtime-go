// Code generated from ark-apis/sdk-templates. DO NOT EDIT.

// Copyright (c) 2026 ByteDance Ltd. and/or its affiliates.
// SPDX-License-Identifier: Apache-2.0
package sandboxmetric

import "github.com/volcengine/ark-runtime-go/arkruntime/model"

// ListResponseWrapper adds response headers to the native data envelope.
type ListResponseWrapper struct {
	ListSandboxMetricsResponse
	model.HttpHeader
}

// GetResponseWrapper preserves the native data envelope and response headers.
type GetResponseWrapper struct {
	GetSandboxMetricsResponse
	model.HttpHeader
}
