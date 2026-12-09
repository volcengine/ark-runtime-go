// Code generated from ark-apis/sdk-templates. DO NOT EDIT.

// Copyright (c) 2026 ByteDance Ltd. and/or its affiliates.
// SPDX-License-Identifier: Apache-2.0

package sandboxsnapshot

import "github.com/volcengine/ark-runtime-go/arkruntime/model"

// SandboxSnapshotResponseWrapper adds HTTP metadata to the generated response.
type SandboxSnapshotResponseWrapper struct {
	SandboxSnapshot
	model.HttpHeader
}

// ListSandboxSnapshotsResponseWrapper preserves HTTP response metadata.
type ListSandboxSnapshotsResponseWrapper struct {
	ListSandboxSnapshotsResponse
	model.HttpHeader
}
