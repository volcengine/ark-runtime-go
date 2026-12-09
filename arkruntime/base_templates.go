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

	bt "github.com/volcengine/ark-runtime-go/arkruntime/model/basetemplate"
)

// ListBaseTemplates lists the public, read-only preset catalog.
func (c *Client) ListBaseTemplates(ctx context.Context, params *bt.BaseTemplatesListParams, setters ...requestOption) (*bt.BaseTemplatesListResponse, error) {
	var limit bt.OptInt64
	var page bt.OptString
	if params != nil {
		limit, page = params.Limit, params.Page
	}
	return c.listBaseTemplates(ctx, "/base_templates", limit, page, setters...)
}

// GetBaseTemplate retrieves the latest immutable configuration version.
func (c *Client) GetBaseTemplate(ctx context.Context, id string, setters ...requestOption) (*bt.BaseTemplateVersion, error) {
	if id == "" {
		return nil, errors.New("missing template id")
	}
	return c.getBaseTemplate(ctx, "/base_templates/"+url.PathEscape(id), setters...)
}

// ListBaseTemplateVersions lists immutable versions, newest first.
func (c *Client) ListBaseTemplateVersions(ctx context.Context, params *bt.BaseTemplatesVersionsParams, setters ...requestOption) (*bt.BaseTemplatesListResponse, error) {
	if params == nil || params.TemplateID == "" {
		return nil, errors.New("missing template id")
	}
	return c.listBaseTemplates(ctx, "/base_templates/"+url.PathEscape(params.TemplateID)+"/versions", params.Limit, params.Page, setters...)
}

// GetBaseTemplateVersion retrieves a specific published version.
func (c *Client) GetBaseTemplateVersion(ctx context.Context, id string, version string, setters ...requestOption) (*bt.BaseTemplateVersion, error) {
	if id == "" || version == "" {
		return nil, errors.New("template id and version string are required")
	}
	return c.getBaseTemplate(ctx, "/base_templates/"+url.PathEscape(id)+"/versions/"+url.PathEscape(version), setters...)
}

func (c *Client) getBaseTemplate(ctx context.Context, path string, setters ...requestOption) (*bt.BaseTemplateVersion, error) {
	wrap := &bt.BaseTemplateResponseWrapper{}
	if err := c.Do(ctx, http.MethodGet, c.fullURL(path), "", "", wrap, append(setters, withBody(nil))...); err != nil {
		return nil, err
	}
	return &wrap.BaseTemplateVersion, nil
}

func (c *Client) listBaseTemplates(ctx context.Context, path string, limit bt.OptInt64, page bt.OptString, setters ...requestOption) (*bt.BaseTemplatesListResponse, error) {
	q := url.Values{}
	if limit.Set {
		if limit.Value < 1 || limit.Value > 100 {
			return nil, errors.New("limit must be between 1 and 100")
		}
		q.Set("limit", strconv.FormatInt(limit.Value, 10))
	}
	if page.Set {
		q.Set("page", page.Value)
	}
	target := c.fullURL(path)
	if len(q) > 0 {
		target += "?" + q.Encode()
	}
	wrap := &bt.BaseTemplatesListResponseWrapper{}
	if err := c.Do(ctx, http.MethodGet, target, "", "", wrap, append(setters, withBody(nil))...); err != nil {
		return nil, err
	}
	return &wrap.BaseTemplatesListResponse, nil
}
