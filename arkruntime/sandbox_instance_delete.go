// Copyright (c) 2026 ByteDance Ltd. and/or its affiliates.
// SPDX-License-Identifier: Apache-2.0

package arkruntime

import (
	"context"
	"net/http"

	"github.com/volcengine/ark-runtime-go/arkruntime/model"
	"github.com/volcengine/ark-runtime-go/arkruntime/model/sandboxinstance"
)

type sandboxDeleteResponse struct {
	model.HttpHeader
	sandboxinstance.SandboxInstance
	released bool
}

func (r *sandboxDeleteResponse) setNoContent() { r.released = true }

func (c *Client) doSandboxInstanceDelete(ctx context.Context, u string, setters ...requestOption) (*sandboxinstance.SandboxInstance, error) {
	var result sandboxDeleteResponse
	if err := c.Do(ctx, http.MethodDelete, u, "", "", &result, append(setters, withBody(nil))...); err != nil {
		return nil, err
	}
	if result.released {
		return nil, nil
	}
	return &result.SandboxInstance, nil
}
