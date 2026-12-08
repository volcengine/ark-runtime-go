// Code generated from ark-apis/sdk-templates. DO NOT EDIT.

// Copyright (c) 2026 ByteDance Ltd. and/or its affiliates.
// SPDX-License-Identifier: Apache-2.0

package arkruntime

import (
	"context"
	"errors"
	"net/http"
	"net/url"
	"strings"

	"github.com/volcengine/ark-runtime-go/arkruntime/pkg/apiquery"

	"github.com/volcengine/ark-runtime-go/arkruntime/model/sandboxinstance"
)

const sandboxInstancesPrefix = "/sandbox_instances"

// CreateSandboxInstance creates an instance from an environment or a base template.
// Reuse the same idempotency key and request body when retrying.
func (c *Client) CreateSandboxInstance(
	ctx context.Context,
	body *sandboxinstance.CreateSandboxInstanceRequest,
	params *sandboxinstance.SandboxInstancesCreateParams,
	setters ...requestOption,
) (*sandboxinstance.SandboxInstance, error) {
	if body == nil {
		return nil, errors.New("missing required request body")
	}
	if params == nil {
		return nil, errors.New("missing required parameters")
	}
	if err := validateSandboxIdempotencyKey(params.IdempotencyKey); err != nil {
		return nil, err
	}
	if err := validateSandboxSource(body); err != nil {
		return nil, err
	}
	if err := body.Validate(); err != nil {
		return nil, err
	}
	opts := append(setters, withBody(body), WithCustomHeader("Idempotency-Key", params.IdempotencyKey))
	wrap := &sandboxinstance.SandboxInstanceResponseWrapper{}
	if err := c.Do(ctx, http.MethodPost, c.fullURL(sandboxInstancesPrefix), "", "", wrap, opts...); err != nil {
		return nil, err
	}
	return &wrap.SandboxInstance, nil
}

// ListSandboxInstances filters by name and instance ID substrings without resuming instances.
// Pass NextPage as Page with the same filters. An empty NextPage ends the listing.
func (c *Client) ListSandboxInstances(
	ctx context.Context,
	params *sandboxinstance.SandboxInstancesListParams,
	setters ...requestOption,
) (*sandboxinstance.ListSandboxInstancesResponse, error) {
	q, err := sandboxinstance.URLQuery(params)
	if err != nil {
		return nil, err
	}
	u := c.fullURL(sandboxInstancesPrefix)
	if encoded := q.Encode(); encoded != "" {
		u += "?" + encoded
	}
	opts := append(setters, withBody(nil))
	wrap := &sandboxinstance.ListSandboxInstancesResponseWrapper{}
	if err := c.Do(ctx, http.MethodGet, u, "", "", wrap, opts...); err != nil {
		return nil, err
	}
	return &wrap.ListSandboxInstancesResponse, nil
}

// GetSandboxInstance reads an instance without starting or resuming its runtime.
func (c *Client) GetSandboxInstance(ctx context.Context, id string, setters ...requestOption) (*sandboxinstance.SandboxInstance, error) {
	if id == "" {
		return nil, errors.New("missing required sandbox id")
	}
	wrap := &sandboxinstance.SandboxInstanceResponseWrapper{}
	if err := c.Do(ctx, http.MethodGet, c.fullURL(sandboxInstancesPrefix+"/"+url.PathEscape(id)), "", "", wrap, append(setters, withBody(nil))...); err != nil {
		return nil, err
	}
	return &wrap.SandboxInstance, nil
}

// UpdateSandboxInstance updates metadata, expiration policy, or the current running interval.
func (c *Client) UpdateSandboxInstance(ctx context.Context, id string, body *sandboxinstance.UpdateSandboxInstanceRequest, setters ...requestOption) (*sandboxinstance.SandboxInstance, error) {
	if id == "" || body == nil {
		return nil, errors.New("missing required sandbox id or request body")
	}
	if err := body.Validate(); err != nil {
		return nil, err
	}
	wrap := &sandboxinstance.SandboxInstanceResponseWrapper{}
	if err := c.Do(ctx, http.MethodPost, c.fullURL(sandboxInstancesPrefix+"/"+url.PathEscape(id)), "", "", wrap, append(setters, withBody(body))...); err != nil {
		return nil, err
	}
	return &wrap.SandboxInstance, nil
}

// DeleteSandboxInstance schedules deletion; it never deletes a business Session.
// HTTP 200 and 202 return an instance. HTTP 204 returns (nil, nil).
func (c *Client) DeleteSandboxInstance(ctx context.Context, params *sandboxinstance.SandboxInstancesRemoveParams, setters ...requestOption) (*sandboxinstance.SandboxInstance, error) {
	if params == nil || params.ID == "" {
		return nil, errors.New("missing required sandbox id")
	}
	q, err := apiquery.Marshal(params)
	if err != nil {
		return nil, err
	}
	u := c.fullURL(sandboxInstancesPrefix + "/" + url.PathEscape(params.ID))
	if encoded := q.Encode(); encoded != "" {
		u += "?" + encoded
	}
	return c.doSandboxInstanceDelete(ctx, u, setters...)
}

// PauseSandboxInstance pauses the sandbox and requires an explicit resume afterwards.
func (c *Client) PauseSandboxInstance(ctx context.Context, body *sandboxinstance.PauseSandboxInstanceRequest, params *sandboxinstance.SandboxInstancesPauseParams, setters ...requestOption) (*sandboxinstance.SandboxInstance, error) {
	if params == nil {
		return nil, errors.New("missing required parameters")
	}
	if body == nil {
		body = &sandboxinstance.PauseSandboxInstanceRequest{}
	}
	return c.controlSandboxInstance(ctx, params.ID, "pause", params.IdempotencyKey, body, setters...)
}

// ResumeSandboxInstance resumes the sandbox with current authorization and optional TTL.
func (c *Client) ResumeSandboxInstance(ctx context.Context, body *sandboxinstance.ResumeSandboxInstanceRequest, params *sandboxinstance.SandboxInstancesResumeParams, setters ...requestOption) (*sandboxinstance.SandboxInstance, error) {
	if params == nil {
		return nil, errors.New("missing required parameters")
	}
	if body == nil {
		body = &sandboxinstance.ResumeSandboxInstanceRequest{}
	}
	if err := body.Validate(); err != nil {
		return nil, err
	}
	return c.controlSandboxInstance(ctx, params.ID, "resume", params.IdempotencyKey, body, setters...)
}

func (c *Client) controlSandboxInstance(ctx context.Context, id, action, key string, body interface{}, setters ...requestOption) (*sandboxinstance.SandboxInstance, error) {
	if id == "" {
		return nil, errors.New("missing required sandbox id")
	}
	if err := validateSandboxIdempotencyKey(key); err != nil {
		return nil, err
	}
	opts := append(setters, withBody(body), WithCustomHeader("Idempotency-Key", key))
	wrap := &sandboxinstance.SandboxInstanceResponseWrapper{}
	if err := c.Do(ctx, http.MethodPost, c.fullURL(sandboxInstancesPrefix+"/"+url.PathEscape(id)+"/"+action), "", "", wrap, opts...); err != nil {
		return nil, err
	}
	return &wrap.SandboxInstance, nil
}

// ListSandboxInstanceEvents reads a stable page of lifecycle history without waking the sandbox.
func (c *Client) ListSandboxInstanceEvents(ctx context.Context, params *sandboxinstance.SandboxInstancesEventsParams, setters ...requestOption) (*sandboxinstance.ListSandboxInstanceEventsResponse, error) {
	if params == nil || params.ID == "" {
		return nil, errors.New("missing required sandbox id")
	}
	q, err := apiquery.Marshal(params)
	if err != nil {
		return nil, err
	}
	u := c.fullURL(sandboxInstancesPrefix + "/" + url.PathEscape(params.ID) + "/events")
	if encoded := q.Encode(); encoded != "" {
		u += "?" + encoded
	}
	wrap := &sandboxinstance.ListSandboxInstanceEventsResponseWrapper{}
	if err := c.Do(ctx, http.MethodGet, u, "", "", wrap, append(setters, withBody(nil))...); err != nil {
		return nil, err
	}
	return &wrap.ListSandboxInstanceEventsResponse, nil
}

// CreateSandboxInstanceTerminal returns a temporary WebShell URL for a running sandbox.
// The URL is a credential: do not log or cache it. Connecting does not extend the sandbox TTL.
func (c *Client) CreateSandboxInstanceTerminal(ctx context.Context, id string, setters ...requestOption) (*sandboxinstance.SandboxTerminal, error) {
	if id == "" {
		return nil, errors.New("missing required sandbox id")
	}
	wrap := &sandboxinstance.SandboxTerminalResponseWrapper{}
	if err := c.Do(ctx, http.MethodPost, c.fullURL(sandboxInstancesPrefix+"/"+url.PathEscape(id)+"/terminal"), "", "", wrap, append(setters, withBody(nil))...); err != nil {
		return nil, err
	}
	return &wrap.SandboxTerminal, nil
}

// validateSandboxSource enforces the cross-field contract not generated by ogen.
func validateSandboxSource(body *sandboxinstance.CreateSandboxInstanceRequest) error {
	count := 0
	for _, id := range []sandboxinstance.OptString{body.EnvironmentID, body.TemplateID} {
		if id.Set {
			count++
			if strings.TrimSpace(id.Value) == "" || strings.TrimSpace(id.Value) != id.Value {
				return errors.New("sandbox source must be a nonempty id")
			}
		}
	}
	if count != 1 {
		return errors.New("exactly one of environment_id and template_id is required")
	}
	if body.TemplateVersion.Set && (!body.TemplateID.Set || body.TemplateVersion.Value == "") {
		return errors.New("template_version requires template_id and must be a nonempty version string")
	}
	return nil
}
