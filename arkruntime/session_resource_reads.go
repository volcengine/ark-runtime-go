// Copyright (c) 2026 ByteDance Ltd. and/or its affiliates.
// SPDX-License-Identifier: Apache-2.0

package arkruntime

import (
	"context"
	"errors"
	"net/http"
	"strconv"

	"github.com/volcengine/ark-runtime-go/arkruntime/model/session"
)

// GetSessionResource reads a single resource visible to the specified session.
func (c *Client) GetSessionResource(ctx context.Context, sessionID, resourceID string, setters ...requestOption) (*session.SessionResource, error) {
	if sessionID == "" || resourceID == "" {
		return nil, errors.New("session_id and resource_id are required")
	}
	path := sessionResourcesPath(sessionID) + "/" + session.PathEscape(resourceID)
	wrap := &session.SessionResourceResponse{}
	if err := c.Do(ctx, http.MethodGet, c.fullURL(path), "", "", wrap, append(setters, withBody(nil))...); err != nil {
		return nil, err
	}
	return &wrap.SessionResource, nil
}

// ListSessionResourcesWithParams uses the same transport and decoder as ListSessionResources.
func (c *Client) ListSessionResourcesWithParams(ctx context.Context, params *session.SessionResourcesListParams, setters ...requestOption) (*session.ListSessionResourcesResponse, error) {
	if params == nil || params.SessionId == "" {
		return nil, errors.New("missing required session_id")
	}
	if limit, ok := params.Limit.Get(); ok {
		setters = append(setters, WithQuery("limit", strconv.FormatInt(int64(limit), 10)))
	}
	if after, ok := params.After.Get(); ok {
		setters = append(setters, WithQuery("after", after))
	}
	return c.ListSessionResources(ctx, params.SessionId, setters...)
}
