// Copyright (c) 2026 ByteDance Ltd. and/or its affiliates.
// SPDX-License-Identifier: Apache-2.0

package arkruntime

import (
	"context"
	"errors"
	"net/http"
	"net/url"

	"github.com/volcengine/ark-runtime-go/arkruntime/pkg/apiquery"

	"github.com/volcengine/ark-runtime-go/arkruntime/model/sandboxinstance"
	"github.com/volcengine/ark-runtime-go/arkruntime/model/sandboxsnapshot"
)

const sandboxSnapshotsPrefix = "/sandbox_snapshots"

func validateSandboxIdempotencyKey(key string) error {
	if key == "" || len(key) > 128 {
		return errors.New("idempotency key must contain 1 to 128 printable ASCII characters")
	}
	for _, ch := range []byte(key) {
		if ch < ' ' || ch > '~' {
			return errors.New("idempotency key must contain printable ASCII characters")
		}
	}
	return nil
}

// CreateSandboxSnapshot creates a durable disk and managed-file snapshot from exactly one source.
func (c *Client) CreateSandboxSnapshot(ctx context.Context, body *sandboxsnapshot.CreateSandboxSnapshotRequest, params *sandboxsnapshot.SandboxSnapshotsCreateParams, setters ...requestOption) (*sandboxsnapshot.SandboxSnapshot, error) {
	if body == nil || params == nil {
		return nil, errors.New("missing required request body or parameters")
	}
	if err := validateSandboxIdempotencyKey(params.IdempotencyKey); err != nil {
		return nil, err
	}
	if body.EnvironmentID.IsSet() == body.SandboxInstanceID.IsSet() {
		return nil, errors.New("exactly one of environment_id and sandbox_instance_id is required")
	}
	if err := body.Validate(); err != nil {
		return nil, err
	}
	opts := append(setters, withBody(body), WithCustomHeader("Idempotency-Key", params.IdempotencyKey))
	wrap := &sandboxsnapshot.SandboxSnapshotResponseWrapper{}
	if err := c.Do(ctx, http.MethodPost, c.fullURL(sandboxSnapshotsPrefix), "", "", wrap, opts...); err != nil {
		return nil, err
	}
	return &wrap.SandboxSnapshot, nil
}

// GetSandboxSnapshot reads a snapshot without resuming its source instance.
func (c *Client) GetSandboxSnapshot(ctx context.Context, id string, setters ...requestOption) (*sandboxsnapshot.SandboxSnapshot, error) {
	if id == "" {
		return nil, errors.New("missing required snapshot id")
	}
	wrap := &sandboxsnapshot.SandboxSnapshotResponseWrapper{}
	opts := append(setters, withBody(nil))
	if err := c.Do(ctx, http.MethodGet, c.fullURL(sandboxSnapshotsPrefix+"/"+url.PathEscape(id)), "", "", wrap, opts...); err != nil {
		return nil, err
	}
	return &wrap.SandboxSnapshot, nil
}

// RestoreSandboxSnapshot creates a new independent instance and obtains fresh authorization.
// Customer TOS data is not rolled back; only mount declarations are preserved.
func (c *Client) RestoreSandboxSnapshot(ctx context.Context, body *sandboxsnapshot.RestoreSandboxSnapshotRequest, params *sandboxsnapshot.SandboxSnapshotsRestoreParams, setters ...requestOption) (*sandboxinstance.SandboxInstance, error) {
	if body == nil || params == nil || params.ID == "" {
		return nil, errors.New("missing required body, parameters or snapshot id")
	}
	if err := validateSandboxIdempotencyKey(params.IdempotencyKey); err != nil {
		return nil, err
	}
	if err := body.Validate(); err != nil {
		return nil, err
	}
	opts := append(setters, withBody(body), WithCustomHeader("Idempotency-Key", params.IdempotencyKey))
	wrap := &sandboxinstance.SandboxInstanceResponseWrapper{}
	if err := c.Do(ctx, http.MethodPost, c.fullURL(sandboxSnapshotsPrefix+"/"+url.PathEscape(params.ID)+"/restore"), "", "", wrap, opts...); err != nil {
		return nil, err
	}
	return &wrap.SandboxInstance, nil
}

// ListSandboxSnapshots lists snapshots in the current account and project.
// Pass NextPage as Page without changing filters. An empty NextPage ends the listing.
func (c *Client) ListSandboxSnapshots(ctx context.Context, params *sandboxsnapshot.SandboxSnapshotsListParams, setters ...requestOption) (*sandboxsnapshot.ListSandboxSnapshotsResponse, error) {
	u := c.fullURL(sandboxSnapshotsPrefix)
	if params != nil {
		q, err := apiquery.Marshal(params)
		if err != nil {
			return nil, err
		}
		if encoded := q.Encode(); encoded != "" {
			u += "?" + encoded
		}
	}
	wrap := &sandboxsnapshot.ListSandboxSnapshotsResponseWrapper{}
	if err := c.Do(ctx, http.MethodGet, u, "", "", wrap, append(setters, withBody(nil))...); err != nil {
		return nil, err
	}
	return &wrap.ListSandboxSnapshotsResponse, nil
}

// DeleteSandboxSnapshot schedules deletion and returns the observable cleanup state.
func (c *Client) DeleteSandboxSnapshot(ctx context.Context, id string, setters ...requestOption) (*sandboxsnapshot.SandboxSnapshot, error) {
	if id == "" {
		return nil, errors.New("missing required snapshot id")
	}
	wrap := &sandboxsnapshot.SandboxSnapshotResponseWrapper{}
	if err := c.Do(ctx, http.MethodDelete, c.fullURL(sandboxSnapshotsPrefix+"/"+url.PathEscape(id)), "", "", wrap, append(setters, withBody(nil))...); err != nil {
		return nil, err
	}
	return &wrap.SandboxSnapshot, nil
}
