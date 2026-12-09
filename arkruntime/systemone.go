// Copyright (c) 2026 ByteDance Ltd. and/or its affiliates.
// SPDX-License-Identifier: Apache-2.0

package arkruntime

import (
	"context"
	"net/http"

	"github.com/volcengine/ark-runtime-go/arkruntime/model/systemone"
)

// EvaluateSystemOne evaluates questions against a shared state synchronously.
// During the beta, pass WithCustomHeader("ark-beta-systemone-api", "true").
func (c *Client) EvaluateSystemOne(ctx context.Context, request *systemone.SystemOneRequest,
	setters ...requestOption,
) (res *systemone.SystemOneResponseWithHeader, err error) {
	setters = append(setters, withBody(request))
	res = &systemone.SystemOneResponseWithHeader{}
	err = c.Do(ctx, http.MethodPost, c.fullURL("/systemone"), resourceTypeEndpoint, string(request.Model), res, setters...)
	return
}
