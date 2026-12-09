// Copyright (c) 2026 ByteDance Ltd. and/or its affiliates.
// SPDX-License-Identifier: Apache-2.0

package arkruntime

import (
	"context"
	"errors"
	"fmt"
	"net/http"

	"github.com/volcengine/ark-runtime-go/arkruntime/model/session"
)

// ForkSession creates a new Session from a completed source-history boundary.
// Omit Sandbox to reuse the source instance. An explicit sandbox ID must match the source instance.
func (c *Client) ForkSession(ctx context.Context, sessionID string, body *session.ForkSessionRequest, setters ...requestOption) (*session.Session, error) {
	if sessionID == "" {
		return nil, errors.New("missing required session_id")
	}
	if body == nil {
		return nil, errors.New("missing required request body")
	}
	u := c.fullURL(fmt.Sprintf("%s/%s/fork", sessionsPrefix, session.PathEscape(sessionID)))
	opts := append(setters, withBody(body))
	wrap := &session.SessionResponse{}
	if err := c.Do(ctx, http.MethodPost, u, "", "", wrap, opts...); err != nil {
		return nil, err
	}
	return &wrap.Session, nil
}
