// Code generated from ark-apis/sdk-templates. DO NOT EDIT.

// Copyright (c) 2026 ByteDance Ltd. and/or its affiliates.
// SPDX-License-Identifier: Apache-2.0

package arkruntime

import (
	"context"
	"errors"
	"net/http"
	"net/url"
	"strconv"
	"strings"

	"github.com/volcengine/ark-runtime-go/arkruntime/model/environment"
)

// CreateEnvironmentBuild starts an asynchronous snapshot build using the current environment or published base template configuration.
// EnvironmentId accepts an Environment ID or a base template ID; template configuration is resolved on the server.
// A repeated key returns the original record. This method sends one request without automatic retries.
func (c *Client) CreateEnvironmentBuild(ctx context.Context, params *environment.EnvironmentBuildsCreateParams, setters ...requestOption) (*environment.EnvironmentBuild, error) {
	if params == nil || params.EnvironmentId == "" {
		return nil, errors.New("missing required environment_id")
	}
	if strings.TrimSpace(params.IdempotencyKey) == "" || len(params.IdempotencyKey) > 128 {
		return nil, errors.New("idempotency key must contain 1 to 128 bytes and must not be blank")
	}
	u := c.fullURL(environmentsPrefix + "/" + url.PathEscape(params.EnvironmentId) + "/builds")
	opts := append(setters, withBody(nil), WithCustomHeader("Idempotency-Key", params.IdempotencyKey))
	req, err := c.newRequest(ctx, http.MethodPost, u, "", "", opts...)
	if err != nil {
		return nil, err
	}
	wrap := &environment.EnvironmentBuildResponse{}
	if err := c.sendControlPlaneRequest(req, wrap); err != nil {
		return nil, err
	}
	return &wrap.EnvironmentBuild, nil
}

// ListEnvironmentBuilds lists independent build records for an environment or base template, newest first.
// EnvironmentId is the same source ID used to create the build; records are scoped to the caller account and project.
// Pass NextCursor as Before for the next page; an omitted Limit defaults to 20 on the server.
func (c *Client) ListEnvironmentBuilds(ctx context.Context, params *environment.EnvironmentBuildsListParams, setters ...requestOption) (*environment.ListEnvironmentBuildsResponse, error) {
	if params == nil || params.EnvironmentId == "" {
		return nil, errors.New("missing required environment_id")
	}
	q := url.Values{}
	if before, ok := params.Before.Get(); ok {
		n, err := strconv.ParseUint(before, 10, 64)
		if err != nil || n == 0 {
			return nil, errors.New("invalid build cursor")
		}
		q.Set("before", before)
	}
	if limit, ok := params.Limit.Get(); ok {
		if limit < 1 || limit > 100 {
			return nil, errors.New("limit must be 1 to 100")
		}
		q.Set("limit", strconv.FormatInt(int64(limit), 10))
	}
	u := c.fullURL(environmentsPrefix + "/" + url.PathEscape(params.EnvironmentId) + "/builds")
	if encoded := q.Encode(); encoded != "" {
		u += "?" + encoded
	}
	wrap := &environment.ListEnvironmentBuildsResponseWrapper{}
	if err := c.doControlPlaneRequest(ctx, http.MethodGet, u, wrap, append(setters, withBody(nil))...); err != nil {
		return nil, err
	}
	return &wrap.ListEnvironmentBuildsResponse, nil
}
