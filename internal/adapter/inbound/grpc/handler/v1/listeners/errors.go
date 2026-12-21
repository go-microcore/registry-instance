// Copyright (c) 2026 Microcore (https://microcore.dev)
// Licensed under the MIT License. See LICENSE file for details.

package listeners

import (
	"go.microcore.dev/runtime/errors"
)

var (
	// ErrInvalidID indicates an invalid ID.
	ErrInvalidID = errors.New(
		errors.ErrValidation,
		"invalid id",
		"INVALID_ID",
	)

	// ErrInvalidType indicates an invalid listener type.
	ErrInvalidType = errors.New(
		errors.ErrValidation,
		"invalid listener type",
		"INVALID_LISTENER_TYPE",
	)
)
