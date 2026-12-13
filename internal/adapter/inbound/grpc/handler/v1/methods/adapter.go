// Copyright (c) 2026 Microcore (https://microcore.dev)
// Licensed under the MIT License. See LICENSE file for details.

package methods

import (
	"context"
	"fmt"
	"log/slog"

	"github.com/google/uuid"
	controllercommonv1 "go.microcore.dev/controller-contract/gen/microcore/controller/common/v1"
	"go.microcore.dev/controller-service/pkg/domain"
	"go.microcore.dev/controller-service/pkg/port/inbound/methods"
	registryservicev1 "go.microcore.dev/registry-contract/gen/microcore/registry/service/v1"
	"google.golang.org/protobuf/types/known/timestamppb"
)

type (
	// AdapterConfig provides methods GRPC adapter handler configuration.
	AdapterConfig struct {
		Logger  *slog.Logger
		Service methods.Methods
	}

	// Adapter handles methods gRPC requests.
	Adapter struct {
		registryservicev1.UnimplementedMethodsServiceServer
		logger  *slog.Logger
		service methods.Methods
	}
)

// NewAdapter creates a new instance of the adapter.
func NewAdapter(config *AdapterConfig) registryservicev1.MethodsServiceServer {
	return &Adapter{
		logger:  config.Logger,
		service: config.Service,
	}
}

// SearchMethods returns methods matching the provided filters.
func (a *Adapter) SearchMethods(
	ctx context.Context,
	req *registryservicev1.SearchMethodsRequest,
) (*registryservicev1.SearchMethodsResponse, error) {
	// Parse action id
	actionID := make([]uuid.UUID, len(req.GetActionId()))
	for i, s := range req.GetActionId() {
		v, err := uuid.Parse(s)
		if err != nil {
			return nil, ErrInvalidActionID
		}

		actionID[i] = v
	}

	// Search methods
	results, err := a.service.Search(
		ctx,
		methods.SearchData{
			ActionID: actionID,
			Method:   req.GetMethod(),
		},
	)
	if err != nil {
		return nil, fmt.Errorf("search methods: %w", err)
	}

	// Make res
	response := make([]*controllercommonv1.Method, len(results.Methods))
	for i := range results.Methods {
		response[i] = a.mapMethod(&results.Methods[i])
	}

	return &registryservicev1.SearchMethodsResponse{
		Methods: response,
	}, nil
}

func (a *Adapter) mapMethod(
	method *domain.Method,
) *controllercommonv1.Method {
	return &controllercommonv1.Method{
		Action: &controllercommonv1.Action{
			Id: method.Action.ID.String(),
			Service: &controllercommonv1.Service{
				Id:       method.Action.Service.ID.String(),
				Name:     method.Action.Service.Name,
				Version:  method.Action.Service.Version,
				System:   method.Action.Service.SystemFlag,
				Platform: method.Action.Service.PlatformFlag,
				Updated:  timestamppb.New(method.Action.Service.Updated),
				Created:  timestamppb.New(method.Action.Service.Created),
			},
			Namespace: method.Action.Namespace,
			Resource:  method.Action.Resource,
			Action:    method.Action.Action,
			Updated:   timestamppb.New(method.Action.Updated),
			Created:   timestamppb.New(method.Action.Created),
		},
		Method:  method.Method,
		Updated: timestamppb.New(method.Updated),
		Created: timestamppb.New(method.Created),
	}
}
