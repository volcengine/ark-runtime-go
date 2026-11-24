// Copyright (c) 2026 ByteDance Ltd. and/or its affiliates.
// SPDX-License-Identifier: Apache-2.0

package arkruntime

import (
	"context"
	"errors"
	"net/http"

	"github.com/volcengine/ark-runtime-go/arkruntime/model/session"
)

// ArchiveSessionWithRequest archives a Session with an optional assertion of its sandbox binding.
// Archiving leaves the independent sandbox running. A nil body preserves ArchiveSession behavior.
func (c *Client) ArchiveSessionWithRequest(ctx context.Context, id string, body *session.ArchiveSessionRequest, setters ...requestOption) (*session.Session, error) {
	if body == nil {
		return c.ArchiveSession(ctx, id, setters...)
	}
	if id == "" {
		return nil, errors.New("missing required session_id")
	}
	wrap := &session.SessionResponse{}
	opts := append(setters, withBody(body))
	if err := c.Do(ctx, http.MethodPost, c.fullURL(sessionsPrefix+"/"+session.PathEscape(id)+"/archive"), "", "", wrap, opts...); err != nil {
		return nil, err
	}
	return &wrap.Session, nil
}
