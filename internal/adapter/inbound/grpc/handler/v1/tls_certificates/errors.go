// Copyright (c) 2026 Microcore (https://microcore.dev)
// Licensed under the MIT License. See LICENSE file for details.

package tls_certificates

import (
	"go.microcore.dev/runtime/errors"
)

var (
	// ErrInvalidID indicates an invalid TLS certificate ID.
	ErrInvalidID = errors.New(
		errors.ErrValidation,
		"invalid TLS certificate ID",
		"INVALID_ID",
	)

	// ErrInvalidTLSProfileID indicates an invalid TLS profile ID.
	ErrInvalidTLSProfileID = errors.New(
		errors.ErrValidation,
		"invalid TLS profile ID",
		"INVALID_TLS_PROFILE_ID",
	)

	// ErrMissingData indicates that update data is missing.
	ErrMissingData = errors.New(
		errors.ErrValidation,
		"update data is required",
		"MISSING_UPDATE_DATA",
	)
)
