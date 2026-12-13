// Copyright (c) 2026 Microcore (https://microcore.dev)
// Licensed under the MIT License. See LICENSE file for details.

package actions

import (
	"context"
	"fmt"
	"log/slog"

	"github.com/google/uuid"
	controllercommonv1 "go.microcore.dev/controller-contract/gen/microcore/controller/common/v1"
	"go.microcore.dev/controller-service/pkg/domain"
	"go.microcore.dev/controller-service/pkg/port/inbound/actions"
	registryservicev1 "go.microcore.dev/registry-contract/gen/microcore/registry/service/v1"
	"google.golang.org/protobuf/types/known/timestamppb"
)

type (
	// AdapterConfig provides actions GRPC adapter handler configuration.
	AdapterConfig struct {
		Logger  *slog.Logger
		Service actions.Actions
	}

	// Adapter handles actions gRPC requests.
	Adapter struct {
		registryservicev1.UnimplementedActionsServiceServer
		logger  *slog.Logger
		service actions.Actions
	}
)

// NewAdapter creates a new instance of the adapter.
func NewAdapter(config *AdapterConfig) registryservicev1.ActionsServiceServer {
	return &Adapter{
		logger:  config.Logger,
		service: config.Service,
	}
}

// SearchActions returns actions matching the provided filters.
func (a *Adapter) SearchActions(
	ctx context.Context,
	req *registryservicev1.SearchActionsRequest,
) (*registryservicev1.SearchActionsResponse, error) {
	// Parse id
	id := make([]uuid.UUID, len(req.GetId()))
	for i, s := range req.GetId() {
		v, err := uuid.Parse(s)
		if err != nil {
			return nil, ErrInvalidID
		}

		id[i] = v
	}

	// Parse service id
	sid := make([]uuid.UUID, len(req.GetServiceId()))
	for i, s := range req.GetServiceId() {
		v, err := uuid.Parse(s)
		if err != nil {
			return nil, fmt.Errorf("parse service id: %w", err)
		}

		sid[i] = v
	}

	// Search actions
	results, err := a.service.Search(
		ctx,
		actions.SearchData{
			ID:        id,
			ServiceID: sid,
			Namespace: req.GetNamespace(),
			Resource:  req.GetResource(),
			Action:    req.GetAction(),
		},
	)
	if err != nil {
		return nil, fmt.Errorf("search actions: %w", err)
	}

	// Make res
	response := make([]*controllercommonv1.Action, len(results.Actions))
	for i := range results.Actions {
		response[i] = a.mapAction(&results.Actions[i])
	}

	return &registryservicev1.SearchActionsResponse{
		Actions: response,
	}, nil
}

func (a *Adapter) mapAction(
	action *domain.Action,
) *controllercommonv1.Action {
	return &controllercommonv1.Action{
		Id: action.ID.String(),
		Service: &controllercommonv1.Service{
			Id:       action.Service.ID.String(),
			Name:     action.Service.Name,
			Version:  action.Service.Version,
			System:   action.Service.SystemFlag,
			Platform: action.Service.PlatformFlag,
			Updated:  timestamppb.New(action.Service.Updated),
			Created:  timestamppb.New(action.Service.Created),
		},
		Namespace: action.Namespace,
		Resource:  action.Resource,
		Action:    action.Action,
		Summary:   action.Summary,
		Updated:   timestamppb.New(action.Updated),
		Created:   timestamppb.New(action.Created),
	}
}
