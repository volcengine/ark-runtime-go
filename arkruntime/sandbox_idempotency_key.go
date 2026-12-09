// Code generated from ark-apis/sdk-templates. DO NOT EDIT.

// Copyright (c) 2026 ByteDance Ltd. and/or its affiliates.
// SPDX-License-Identifier: Apache-2.0

package arkruntime

import "errors"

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
