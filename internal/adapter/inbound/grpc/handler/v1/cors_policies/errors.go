// Copyright (c) 2026 Microcore (https://microcore.dev)
// Licensed under the MIT License. See LICENSE file for details.

package cors_policies

import (
	"go.microcore.dev/runtime/errors"
)

var (
	// ErrInvalidID indicates an invalid CORS policy ID.
	ErrInvalidID = errors.New(
		errors.ErrValidation,
		"invalid CORS policy ID",
		"INVALID_ID",
	)

	// ErrInvalidVirtualHostID indicates an invalid virtual host ID.
	ErrInvalidVirtualHostID = errors.New(
		errors.ErrValidation,
		"invalid virtual host ID",
		"INVALID_VIRTUAL_HOST_ID",
	)

	// ErrMissingData indicates that update data is missing.
	ErrMissingData = errors.New(
		errors.ErrValidation,
		"update data is required",
		"MISSING_UPDATE_DATA",
	)
)
