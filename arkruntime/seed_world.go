// Copyright (c) 2026 ByteDance Ltd. and/or its affiliates.
// SPDX-License-Identifier: Apache-2.0

package arkruntime

import (
	"context"
	"errors"
	"net/http"
	"net/url"

	"github.com/volcengine/ark-runtime-go/arkruntime/model/seedworld"
)

const (
	seedWorldsPath        = "/seed_world/worlds"
	seedWorldSessionsPath = "/seed_world/sessions"
)

// CreateSeedWorld starts a World build. Check its status with GetSeedWorld before creating a Session.
func (c *Client) CreateSeedWorld(ctx context.Context, request *seedworld.CreateSeedWorldRequest, setters ...requestOption) (*seedworld.CreateSeedWorldResponseWithHeader, error) {
	if request == nil {
		return nil, errors.New("missing required request body")
	}
	res := &seedworld.CreateSeedWorldResponseWithHeader{}
	err := c.Do(ctx, http.MethodPost, c.fullURL(seedWorldsPath), resourceTypeEndpoint, request.Model, res, append(setters, withBody(request))...)
	return res, err
}

// GetSeedWorld retrieves the current build status of a World.
func (c *Client) GetSeedWorld(ctx context.Context, worldID string, setters ...requestOption) (*seedworld.GetSeedWorldResponseWithHeader, error) {
	if worldID == "" {
		return nil, errors.New("missing required world_id parameter")
	}
	path := seedWorldsPath + "/" + url.PathEscape(worldID)
	res := &seedworld.GetSeedWorldResponseWithHeader{}
	err := c.Do(ctx, http.MethodGet, c.fullURL(path), "", "", res, append(setters, withBody(nil))...)
	return res, err
}

// DeleteSeedWorld deletes a World. The service returns HTTP 200 with an empty body.
func (c *Client) DeleteSeedWorld(ctx context.Context, worldID string, setters ...requestOption) error {
	if worldID == "" {
		return errors.New("missing required world_id parameter")
	}
	path := seedWorldsPath + "/" + url.PathEscape(worldID)
	return c.Do(ctx, http.MethodDelete, c.fullURL(path), "", "", nil, append(setters, withBody(nil))...)
}

// CreateSeedWorldSession creates a Session for a ready World and returns its connection information.
func (c *Client) CreateSeedWorldSession(ctx context.Context, request *seedworld.CreateSeedWorldSessionRequest, setters ...requestOption) (*seedworld.CreateSeedWorldSessionResponseWithHeader, error) {
	if request == nil {
		return nil, errors.New("missing required request body")
	}
	res := &seedworld.CreateSeedWorldSessionResponseWithHeader{}
	err := c.Do(ctx, http.MethodPost, c.fullURL(seedWorldSessionsPath), "", "", res, append(setters, withBody(request))...)
	return res, err
}

// GetSeedWorldSession retrieves the current Session status and any available artifacts.
func (c *Client) GetSeedWorldSession(ctx context.Context, sessionID string, setters ...requestOption) (*seedworld.GetSeedWorldSessionResponseWithHeader, error) {
	if sessionID == "" {
		return nil, errors.New("missing required session_id parameter")
	}
	path := seedWorldSessionsPath + "/" + url.PathEscape(sessionID)
	res := &seedworld.GetSeedWorldSessionResponseWithHeader{}
	err := c.Do(ctx, http.MethodGet, c.fullURL(path), "", "", res, append(setters, withBody(nil))...)
	return res, err
}
