// Copyright (c) 2026 ByteDance Ltd. and/or its affiliates.
// SPDX-License-Identifier: Apache-2.0

package seedworld

import "github.com/volcengine/ark-runtime-go/arkruntime/model"

// CreateSeedWorldResponseWithHeader includes the World creation response and its HTTP headers.
type CreateSeedWorldResponseWithHeader struct {
	CreateSeedWorldResponse
	model.HttpHeader
}

// GetSeedWorldResponseWithHeader includes the World snapshot and its HTTP headers.
type GetSeedWorldResponseWithHeader struct {
	GetSeedWorldResponse
	model.HttpHeader
}

// CreateSeedWorldSessionResponseWithHeader includes the Session creation response and its HTTP headers.
type CreateSeedWorldSessionResponseWithHeader struct {
	CreateSeedWorldSessionResponse
	model.HttpHeader
}

// GetSeedWorldSessionResponseWithHeader includes the Session snapshot and its HTTP headers.
type GetSeedWorldSessionResponseWithHeader struct {
	GetSeedWorldSessionResponse
	model.HttpHeader
}
