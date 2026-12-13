// Copyright (c) 2026 Microcore (https://microcore.dev)
// Licensed under the MIT License. See LICENSE file for details.

package services

import (
	"context"
	"fmt"
	"log/slog"

	"github.com/google/uuid"
	controllercommonv1 "go.microcore.dev/controller-contract/gen/microcore/controller/common/v1"
	"go.microcore.dev/controller-service/pkg/domain"
	"go.microcore.dev/controller-service/pkg/port/inbound/services"
	registryservicev1 "go.microcore.dev/registry-contract/gen/microcore/registry/service/v1"
	"google.golang.org/protobuf/types/known/timestamppb"
)

type (
	// AdapterConfig provides services GRPC adapter handler configuration.
	AdapterConfig struct {
		Logger  *slog.Logger
		Service services.Services
	}

	// Adapter handles services gRPC requests.
	Adapter struct {
		registryservicev1.UnimplementedServicesServiceServer
		logger  *slog.Logger
		service services.Services
	}
)

// NewAdapter creates a new instance of the adapter.
func NewAdapter(config *AdapterConfig) registryservicev1.ServicesServiceServer {
	return &Adapter{
		logger:  config.Logger,
		service: config.Service,
	}
}

// SearchServices returns services matching the provided filters.
func (a *Adapter) SearchServices(
	ctx context.Context,
	req *registryservicev1.SearchServicesRequest,
) (*registryservicev1.SearchServicesResponse, error) {
	// Parse id
	id := make([]uuid.UUID, len(req.GetId()))
	for i, s := range req.GetId() {
		v, err := uuid.Parse(s)
		if err != nil {
			return nil, ErrInvalidID
		}

		id[i] = v
	}

	// Search services
	results, err := a.service.Search(
		ctx,
		services.SearchData{
			ID:           id,
			Name:         req.GetName(),
			Version:      req.GetVersion(),
			SystemFlag:   req.GetSystem(),
			PlatformFlag: req.GetPlatform(),
		},
	)
	if err != nil {
		return nil, fmt.Errorf("search services: %w", err)
	}

	// Make res
	response := make([]*controllercommonv1.Service, len(results.Services))
	for i := range results.Services {
		response[i] = a.mapService(&results.Services[i])
	}

	return &registryservicev1.SearchServicesResponse{
		Services: response,
	}, nil
}

func (a *Adapter) mapService(
	service *domain.Service,
) *controllercommonv1.Service {
	return &controllercommonv1.Service{
		Id:       service.ID.String(),
		Name:     service.Name,
		Version:  service.Version,
		System:   service.SystemFlag,
		Platform: service.PlatformFlag,
		Updated:  timestamppb.New(service.Updated),
		Created:  timestamppb.New(service.Created),
	}
}
