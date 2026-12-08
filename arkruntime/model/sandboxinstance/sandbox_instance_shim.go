// Code generated from ark-apis/sdk-templates. DO NOT EDIT.

// Copyright (c) 2026 ByteDance Ltd. and/or its affiliates.
// SPDX-License-Identifier: Apache-2.0

package sandboxinstance

import (
	"net/url"

	"github.com/volcengine/ark-runtime-go/arkruntime/model"
	"github.com/volcengine/ark-runtime-go/arkruntime/pkg/apiquery"
)

// ListSandboxInstancesResponseWrapper adds HTTP response headers to the generated model.
type ListSandboxInstancesResponseWrapper struct {
	ListSandboxInstancesResponse
	model.HttpHeader
}

// SandboxInstanceResponseWrapper adds HTTP response headers to the generated model.
type SandboxInstanceResponseWrapper struct {
	SandboxInstance
	model.HttpHeader
}

// URLQuery encodes the generated list parameters, preserving omitted fields.
func URLQuery(params *SandboxInstancesListParams) (url.Values, error) {
	if params == nil {
		return url.Values{}, nil
	}
	return apiquery.Marshal(params)
}

// ListSandboxInstanceEventsResponseWrapper preserves HTTP response metadata.
type ListSandboxInstanceEventsResponseWrapper struct {
	ListSandboxInstanceEventsResponse
	model.HttpHeader
}

// SandboxTerminalResponseWrapper preserves response headers for the temporary connection.
type SandboxTerminalResponseWrapper struct {
	SandboxTerminal
	model.HttpHeader
}
