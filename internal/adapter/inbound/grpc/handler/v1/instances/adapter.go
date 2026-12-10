// Copyright (c) 2026 Microcore (https://microcore.dev)
// Licensed under the MIT License. See LICENSE file for details.

package instances

import (
	"context"
	"fmt"
	"log/slog"

	"github.com/google/uuid"
	controllercommonv1 "go.microcore.dev/controller-contract/gen/microcore/controller/common/v1"
	"go.microcore.dev/controller-service/pkg/domain"
	"go.microcore.dev/controller-service/pkg/port/inbound/instances"
	registryservicev1 "go.microcore.dev/registry-contract/gen/microcore/registry/service/v1"
	"google.golang.org/protobuf/types/known/timestamppb"
)

type (
	// AdapterConfig provides instances GRPC adapter handler configuration.
	AdapterConfig struct {
		Logger  *slog.Logger
		Service instances.Instances
	}

	// Adapter handles instances gRPC requests.
	Adapter struct {
		registryservicev1.UnimplementedInstancesServiceServer
		logger  *slog.Logger
		service instances.Instances
	}
)

// NewAdapter creates a new instance of the adapter.
func NewAdapter(config *AdapterConfig) registryservicev1.InstancesServiceServer {
	return &Adapter{
		logger:  config.Logger,
		service: config.Service,
	}
}

// SearchInstances returns instances matching the provided filters.
func (a *Adapter) SearchInstances(
	ctx context.Context,
	req *registryservicev1.SearchInstancesRequest,
) (*registryservicev1.SearchInstancesResponse, error) {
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

	// Map status filter
	status := make([]domain.InstanceStatus, len(req.GetStatus()))
	for i, s := range req.GetStatus() {
		status[i] = domain.InstanceStatus(controllercommonv1.InstanceStatus_name[int32(s)])
	}

	// Serach instances
	results, err := a.service.Search(
		ctx,
		instances.SearchData{
			ID:        id,
			ServiceID: sid,
			Status:    status,
			Host:      req.GetHost(),
			Port:      req.GetPort(),
		},
	)
	if err != nil {
		return nil, fmt.Errorf("search instances: %w", err)
	}

	// Make res
	response := make([]*controllercommonv1.Instance, len(results.Instances))
	for i := range results.Instances {
		response[i] = a.mapInstance(&results.Instances[i])
	}

	return &registryservicev1.SearchInstancesResponse{
		Instances: response,
	}, nil
}

func (a *Adapter) mapInstance(
	instance *domain.Instance,
) *controllercommonv1.Instance {
	return &controllercommonv1.Instance{
		Id: instance.ID.String(),
		Service: &controllercommonv1.Service{
			Id:       instance.Service.ID.String(),
			Name:     instance.Service.Name,
			Version:  instance.Service.Version,
			System:   instance.Service.SystemFlag,
			Platform: instance.Service.PlatformFlag,
			Updated:  timestamppb.New(instance.Service.Updated),
			Created:  timestamppb.New(instance.Service.Created),
		},
		Status:        controllercommonv1.InstanceStatus(controllercommonv1.InstanceStatus_value[string(instance.Status)]),
		Host:          instance.Host,
		Port:          instance.Port,
		LastHeartbeat: timestamppb.New(instance.LastHeartbeat),
		Updated:       timestamppb.New(instance.Updated),
		Created:       timestamppb.New(instance.Created),
	}
}
