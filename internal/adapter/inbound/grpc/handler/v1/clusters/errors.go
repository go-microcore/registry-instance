// Copyright (c) 2026 Microcore (https://microcore.dev)
// Licensed under the MIT License. See LICENSE file for details.

package clusters

import (
	"go.microcore.dev/runtime/errors"
)

var (
	// ErrInvalidID indicates an invalid cluster ID.
	ErrInvalidID = errors.New(
		errors.ErrValidation,
		"invalid cluster ID",
		"INVALID_ID",
	)

	// ErrInvalidDiscoveryType indicates an invalid cluster discovery type.
	ErrInvalidDiscoveryType = errors.New(
		errors.ErrValidation,
		"invalid cluster discovery type",
		"INVALID_DISCOVERY_TYPE",
	)

	// ErrInvalidProtocol indicates an invalid cluster protocol.
	ErrInvalidProtocol = errors.New(
		errors.ErrValidation,
		"invalid cluster protocol",
		"INVALID_PROTOCOL",
	)

	// ErrInvalidLBPolicy indicates an invalid cluster load balancing policy.
	ErrInvalidLBPolicy = errors.New(
		errors.ErrValidation,
		"invalid cluster load balancing policy",
		"INVALID_LB_POLICY",
	)

	// ErrMissingData indicates that update data is missing.
	ErrMissingData = errors.New(
		errors.ErrValidation,
		"update data is required",
		"MISSING_UPDATE_DATA",
	)
)
