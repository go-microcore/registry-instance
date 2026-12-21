// Copyright (c) 2026 Microcore (https://microcore.dev)
// Licensed under the MIT License. See LICENSE file for details.

package cluster_endpoints

import (
	"go.microcore.dev/runtime/errors"
)

var (
	// ErrInvalidID indicates an invalid cluster endpoint ID.
	ErrInvalidID = errors.New(
		errors.ErrValidation,
		"invalid cluster endpoint ID",
		"INVALID_ID",
	)

	// ErrInvalidClusterID indicates an invalid cluster ID.
	ErrInvalidClusterID = errors.New(
		errors.ErrValidation,
		"invalid cluster ID",
		"INVALID_CLUSTER_ID",
	)

	// ErrMissingData indicates that update data is missing.
	ErrMissingData = errors.New(
		errors.ErrValidation,
		"update data is required",
		"MISSING_UPDATE_DATA",
	)
)
