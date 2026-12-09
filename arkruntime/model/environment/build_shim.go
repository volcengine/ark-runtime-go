// Code generated from ark-apis/sdk-templates. DO NOT EDIT.

// Copyright (c) 2026 ByteDance Ltd. and/or its affiliates.
// SPDX-License-Identifier: Apache-2.0

package environment

import "github.com/volcengine/ark-runtime-go/arkruntime/model"

// EnvironmentBuildResponse wraps a build and its HTTP metadata.
type EnvironmentBuildResponse struct {
	EnvironmentBuild
	model.HttpHeader
}

// ListEnvironmentBuildsResponseWrapper wraps the native paginated response.
type ListEnvironmentBuildsResponseWrapper struct {
	ListEnvironmentBuildsResponse
	model.HttpHeader
}
