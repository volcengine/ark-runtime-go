// Copyright (c) 2026 ByteDance Ltd. and/or its affiliates.
// SPDX-License-Identifier: Apache-2.0

package arkruntime

import (
	"context"
	"errors"
	"net/http"

	"github.com/volcengine/ark-runtime-go/arkruntime/model/audiogeneration"
)

// GenerateAudio calls POST /contents/generations for synchronous reference
// generation, audio separation, or video dubbing.
func (c *Client) GenerateAudio(
	ctx context.Context,
	request *audiogeneration.AudioGenerationRequest,
	setters ...requestOption,
) (res *audiogeneration.AudioGenerationResponseWithHeader, err error) {
	if request == nil {
		err = errors.New("missing required request body")
		return
	}
	setters = append(setters, withBody(request))
	res = &audiogeneration.AudioGenerationResponseWithHeader{}
	err = c.Do(ctx, http.MethodPost, c.fullURL("/contents/generations"), resourceTypeEndpoint, string(request.Model), res, setters...)
	return
}
