// Copyright (c) 2026 Microcore (https://microcore.dev)
// Licensed under the MIT License. See LICENSE file for details.

package routes

import (
	"go.microcore.dev/runtime/errors"
)

var (
	// ErrInvalidID indicates an invalid route ID.
	ErrInvalidID = errors.New(
		errors.ErrValidation,
		"route ID is invalid",
		"INVALID_ROUTE_ID",
	)

	// ErrInvalidVirtualHostID indicates an invalid virtual host ID.
	ErrInvalidVirtualHostID = errors.New(
		errors.ErrValidation,
		"virtual host ID is invalid",
		"INVALID_VIRTUAL_HOST_ID",
	)

	// ErrInvalidClusterID indicates an invalid cluster ID.
	ErrInvalidClusterID = errors.New(
		errors.ErrValidation,
		"cluster ID is invalid",
		"INVALID_CLUSTER_ID",
	)

	// ErrInvalidPathMatchType indicates an invalid route path match type.
	ErrInvalidPathMatchType = errors.New(
		errors.ErrValidation,
		"route path match type is invalid",
		"INVALID_ROUTE_PATH_MATCH_TYPE",
	)

	// ErrMissingData indicates that update data is missing.
	ErrMissingData = errors.New(
		errors.ErrValidation,
		"update data is required",
		"MISSING_UPDATE_DATA",
	)
)
