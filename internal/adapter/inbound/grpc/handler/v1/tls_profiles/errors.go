// Copyright (c) 2026 Microcore (https://microcore.dev)
// Licensed under the MIT License. See LICENSE file for details.

package tls_profiles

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

	// ErrInvalidListenerID indicates an invalid listener ID.
	ErrInvalidListenerID = errors.New(
		errors.ErrValidation,
		"invalid listener id",
		"INVALID_LISTENER_ID",
	)

	// ErrMissingData indicates that update data is missing.
	ErrMissingData = errors.New(
		errors.ErrValidation,
		"update data is required",
		"MISSING_UPDATE_DATA",
	)
)
