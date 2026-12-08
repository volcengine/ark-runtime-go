// Code generated from ark-apis/sdk-templates. DO NOT EDIT.

// Copyright (c) 2026 ByteDance Ltd. and/or its affiliates.
// SPDX-License-Identifier: Apache-2.0

package basetemplate

import "github.com/volcengine/ark-runtime-go/arkruntime/model"

// BaseTemplateResponseWrapper retains response headers with the immutable version.
type BaseTemplateResponseWrapper struct {
	BaseTemplateVersion
	model.HttpHeader
}

// BaseTemplatesListResponseWrapper retains list response headers.
type BaseTemplatesListResponseWrapper struct {
	BaseTemplatesListResponse
	model.HttpHeader
}
