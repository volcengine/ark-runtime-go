// Copyright (c) 2026 ByteDance Ltd. and/or its affiliates.
// SPDX-License-Identifier: Apache-2.0

package session

import (
	"context"
	"errors"
	"io"
	"math/rand"
	"sync"
	"time"

	"github.com/volcengine/ark-runtime-go/arkruntime/utils"
)

type sessionStream struct {
	ctx      context.Context
	cancel   context.CancelFunc
	mu       sync.Mutex
	raw      *utils.EventStreamDecoder
	open     func() (*utils.EventStreamDecoder, bool, time.Duration, error)
	notify   func(string)
	lastID   string
	attempts int
}

// NewSessionStreamDecoder binds a session SSE decoder to its cancellable transport.
// A nil opener disables reconnect. The opener reports whether a failure is transient and the server-specified minimum retry delay.
func NewSessionStreamDecoder(ctx context.Context, cancel context.CancelFunc, raw *utils.EventStreamDecoder,
	open func() (*utils.EventStreamDecoder, bool, time.Duration, error), notify func(string)) *StreamDecoder {
	return &StreamDecoder{stream: &sessionStream{ctx: ctx, cancel: cancel, raw: raw, open: open, notify: notify}}
}

func (s *sessionStream) close() error {
	s.cancel()
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.raw.Close()
}

func (s *sessionStream) next() error {
	for {
		if err := s.ctx.Err(); err != nil {
			return err
		}
		if s.raw.NextSession() {
			s.attempts = 0
			if len(s.raw.Event().Data) == 0 {
				continue
			}
			return nil
		}
		if s.open == nil {
			return s.raw.Err()
		}
		if err := s.reopen(); err != nil {
			return err
		}
	}
}

func (s *sessionStream) reopen() error {
	s.mu.Lock()
	_ = s.raw.Close()
	s.mu.Unlock()
	const maxAttempts = 3
	var retryAfter time.Duration
	for s.attempts < maxAttempts {
		delay := time.Duration(100+rand.Intn(101)) * time.Millisecond << s.attempts
		if retryAfter > delay {
			delay = retryAfter
		}
		s.attempts++
		select {
		case <-s.ctx.Done():
			return s.ctx.Err()
		case <-time.After(delay):
		}
		raw, retry, wait, err := s.open()
		if err != nil {
			if !retry || s.attempts == maxAttempts {
				return err
			}
			retryAfter = wait
			continue
		}
		s.mu.Lock()
		if err := s.ctx.Err(); err != nil {
			s.mu.Unlock()
			_ = raw.Close()
			return err
		}
		s.raw = raw
		s.mu.Unlock()
		if s.notify != nil {
			s.notify(s.lastID)
		}
		return nil
	}
	if err := s.raw.Err(); !errors.Is(err, io.EOF) {
		return err
	}
	return errors.New("session stream disconnected after 3 reconnect attempts")
}
