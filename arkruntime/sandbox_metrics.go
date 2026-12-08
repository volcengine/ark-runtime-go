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

	sm "github.com/volcengine/ark-runtime-go/arkruntime/model/sandboxmetric"
)

// ListSandboxMetrics retrieves the latest available samples for up to 100 distinct instance IDs.
// The response map omits instances with no sample. An inaccessible or missing ID fails the whole request.
func (c *Client) ListSandboxMetrics(ctx context.Context, params *sm.SandboxMetricsListParams, setters ...requestOption) (*sm.ListSandboxMetricsResponse, error) {
	if params == nil || len(params.Ids) < 1 || len(params.Ids) > 100 {
		return nil, errors.New("ids must contain 1 to 100 ids")
	}
	seen := make(map[string]bool, len(params.Ids))
	for _, id := range params.Ids {
		if id == "" || strings.TrimSpace(id) != id || strings.Contains(id, ",") || seen[id] {
			return nil, errors.New("ids must contain distinct nonempty ids")
		}
		seen[id] = true
	}
	target, err := c.sandboxMetricsURL("/sandbox_instances/metrics", url.Values{"ids": params.Ids})
	if err != nil {
		return nil, err
	}
	wrap := &sm.ListResponseWrapper{}
	if err := c.Do(ctx, http.MethodGet, target, "", "", wrap, append(setters, withBody(nil))...); err != nil {
		return nil, err
	}
	return &wrap.ListSandboxMetricsResponse, nil
}

// GetSandboxMetrics retrieves historical samples for an instance. Start and End are optional Unix seconds.
// When both are set, Start must precede End. An empty slice means there were no samples.
func (c *Client) GetSandboxMetrics(ctx context.Context, params *sm.SandboxMetricsRetrieveParams, setters ...requestOption) ([]sm.SandboxMetric, error) {
	if params == nil || params.ID == "" {
		return nil, errors.New("sandbox id is required")
	}
	if params.Start.Set && params.Start.Value < 0 || params.End.Set && params.End.Value < 0 || params.Start.Set && params.End.Set && params.Start.Value >= params.End.Value {
		return nil, errors.New("invalid sandbox metrics interval")
	}
	q := url.Values{}
	if params.Start.Set {
		q.Set("start", strconv.FormatInt(params.Start.Value, 10))
	}
	if params.End.Set {
		q.Set("end", strconv.FormatInt(params.End.Value, 10))
	}
	target, err := c.sandboxMetricsURL("/sandbox_instances/"+url.PathEscape(params.ID)+"/metrics", q)
	if err != nil {
		return nil, err
	}
	wrap := &sm.GetResponseWrapper{}
	if err := c.Do(ctx, http.MethodGet, target, "", "", wrap, append(setters, withBody(nil))...); err != nil {
		return nil, err
	}
	return wrap.Data, nil
}

// sandboxMetricsURL keeps the standard OpenAPI base path and repeated ids parameters.
func (c *Client) sandboxMetricsURL(path string, q url.Values) (string, error) {
	base, err := url.Parse(strings.TrimRight(c.config.BaseURL, "/") + "/")
	if err != nil {
		return "", err
	}
	route, err := url.Parse(strings.TrimPrefix(path, "/"))
	if err != nil {
		return "", err
	}
	target := base.ResolveReference(route)
	target.RawQuery = q.Encode()
	return target.String(), nil
}
