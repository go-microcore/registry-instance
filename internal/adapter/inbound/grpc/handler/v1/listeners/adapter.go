// Copyright (c) 2026 Microcore (https://microcore.dev)
// Licensed under the MIT License. See LICENSE file for details.

package listeners

import (
	"context"
	"errors"
	"fmt"
	"log/slog"

	"github.com/google/uuid"
	auditclient "go.microcore.dev/audit-sdk/client"
	"go.microcore.dev/controller-service/pkg/domain"
	"go.microcore.dev/controller-service/pkg/port/inbound/listeners"
	registryservicev1 "go.microcore.dev/registry-contract/gen/microcore/registry/service/v1"
	"google.golang.org/protobuf/types/known/emptypb"
	"google.golang.org/protobuf/types/known/timestamppb"
)

type (
	// AdapterConfig provides listeners gRPC adapter handler configuration.
	AdapterConfig struct {
		Logger      *slog.Logger
		Service     listeners.Listeners
		AuditClient auditclient.Client
	}

	// Adapter handles listeners gRPC requests.
	Adapter struct {
		registryservicev1.UnimplementedListenersServiceServer
		logger      *slog.Logger
		service     listeners.Listeners
		auditClient auditclient.Client
	}
)

// NewAdapter creates a new instance of the adapter.
func NewAdapter(config *AdapterConfig) registryservicev1.ListenersServiceServer {
	return &Adapter{
		logger:      config.Logger,
		service:     config.Service,
		auditClient: config.AuditClient,
	}
}

// CreateListener creates a new listener from the request data.
func (a *Adapter) CreateListener(
	ctx context.Context,
	req *registryservicev1.CreateListenerRequest,
) (*registryservicev1.CreateListenerResponse, error) {
	// Map listener type
	listenerType, err := a.mapListenerType(req.GetType())
	if err != nil {
		return nil, err
	}

	// Create audit metadata
	auditmd := map[string]any{
		"type":    string(listenerType),
		"address": req.GetAddress(),
		"port":    req.GetPort(),
		"system":  req.GetSystem(),
	}

	// Create listener
	result, err := a.service.Create(
		ctx,
		listeners.CreateData{
			Type:    listenerType,
			Address: req.GetAddress(),
			Port:    req.GetPort(),
			System:  req.GetSystem(),
		},
	)
	if err != nil {
		a.auditClient.Log(
			ctx,
			&auditclient.WriteData{
				Operation: nil,
				Actor:     nil,
				Metadata:  auditmd,
				Status:    auditclient.StatusError,
				Result: map[string]any{
					"error": err.Error(),
				},
			},
		)

		return nil, fmt.Errorf("create listener: %w", err)
	}

	a.auditClient.Log(
		ctx,
		&auditclient.WriteData{
			Operation: nil,
			Actor:     nil,
			Metadata:  auditmd,
			Status:    auditclient.StatusSuccess,
			Result: map[string]any{
				"id": result.ID.String(),
			},
		},
	)

	return &registryservicev1.CreateListenerResponse{
		Listener: a.mapListener(result),
	}, nil
}

// UpdateListener updates a listener by ID.
func (a *Adapter) UpdateListener(
	ctx context.Context,
	req *registryservicev1.UpdateListenerRequest,
) (*emptypb.Empty, error) {
	// Create audit metadata
	auditmd := map[string]any{
		"id": req.GetId(),
	}

	// Parse ID
	id, err := uuid.Parse(req.GetId())
	if err != nil {
		return nil, ErrInvalidID
	}

	// Get data
	if req.GetData() == nil {
		return nil, errors.New("update listener: data is required")
	}

	data := listeners.UpdateData{}

	if req.GetData().Type != nil {
		listenerType, err := a.mapListenerType(req.GetData().GetType())
		if err != nil {
			return nil, err
		}

		data.Type = &listenerType
	}

	if req.GetData().Address != nil {
		address := req.GetData().GetAddress()

		data.Address = &address
	}

	if req.GetData().Port != nil {
		port := req.GetData().GetPort()

		data.Port = &port
	}

	if req.GetData().System != nil {
		system := req.GetData().GetSystem()

		data.System = &system
	}

	if data.Type != nil {
		auditmd["new_type"] = string(*data.Type)
	}

	if data.Address != nil {
		auditmd["new_address"] = *data.Address
	}

	if data.Port != nil {
		auditmd["new_port"] = *data.Port
	}

	if data.System != nil {
		auditmd["new_system"] = *data.System
	}

	// Update listener
	if err := a.service.Update(
		ctx,
		id,
		data,
	); err != nil {
		a.auditClient.Log(
			ctx,
			&auditclient.WriteData{
				Operation: nil,
				Actor:     nil,
				Metadata:  auditmd,
				Status:    auditclient.StatusError,
				Result: map[string]any{
					"error": err.Error(),
				},
			},
		)

		return nil, fmt.Errorf("update listener: %w", err)
	}

	a.auditClient.Log(
		ctx,
		&auditclient.WriteData{
			Operation: nil,
			Actor:     nil,
			Metadata:  auditmd,
			Status:    auditclient.StatusSuccess,
			Result:    nil,
		},
	)

	return &emptypb.Empty{}, nil
}

// SearchListener returns listeners matching the provided filters.
func (a *Adapter) SearchListener(
	ctx context.Context,
	req *registryservicev1.SearchListenerRequest,
) (*registryservicev1.SearchListenerResponse, error) {
	// Parse IDs
	id := make([]uuid.UUID, len(req.GetId()))
	for i, value := range req.GetId() {
		v, err := uuid.Parse(value)
		if err != nil {
			return nil, ErrInvalidID
		}

		id[i] = v
	}

	// Map listener types
	listenerTypes := make([]domain.ListenerType, len(req.GetType()))
	for i, value := range req.GetType() {
		listenerType, err := a.mapListenerType(value)
		if err != nil {
			return nil, err
		}

		listenerTypes[i] = listenerType
	}

	// Map system filter
	var system *bool

	if req.System != nil {
		value := req.GetSystem()

		system = &value
	}

	// Search listeners
	results, err := a.service.Search(
		ctx,
		listeners.SearchData{
			ID:      id,
			Type:    listenerTypes,
			Address: req.GetAddress(),
			Port:    req.GetPort(),
			System:  system,
		},
	)
	if err != nil {
		return nil, fmt.Errorf("search listeners: %w", err)
	}

	// Make response
	response := make([]*registryservicev1.Listener, len(results))
	for i := range results {
		response[i] = a.mapListener(&results[i])
	}

	return &registryservicev1.SearchListenerResponse{
		Listeners: response,
	}, nil
}

// DeleteListener deletes a listener by ID.
func (a *Adapter) DeleteListener(
	ctx context.Context,
	req *registryservicev1.DeleteListenerRequest,
) (*emptypb.Empty, error) {
	// Create audit metadata
	auditmd := map[string]any{
		"id": req.GetId(),
	}

	// Parse ID
	id, err := uuid.Parse(req.GetId())
	if err != nil {
		return nil, ErrInvalidID
	}

	// Delete listener
	if err := a.service.Delete(
		ctx,
		id,
	); err != nil {
		a.auditClient.Log(
			ctx,
			&auditclient.WriteData{
				Operation: nil,
				Actor:     nil,
				Metadata:  auditmd,
				Status:    auditclient.StatusError,
				Result: map[string]any{
					"error": err.Error(),
				},
			},
		)

		return nil, fmt.Errorf("delete listener: %w", err)
	}

	a.auditClient.Log(
		ctx,
		&auditclient.WriteData{
			Operation: nil,
			Actor:     nil,
			Metadata:  auditmd,
			Status:    auditclient.StatusSuccess,
			Result:    nil,
		},
	)

	return &emptypb.Empty{}, nil
}

func (a *Adapter) mapListener(
	listener *domain.Listener,
) *registryservicev1.Listener {
	return &registryservicev1.Listener{
		Id:      listener.ID.String(),
		Type:    a.mapListenerTypeToProto(listener.Type),
		Address: listener.Address,
		Port:    listener.Port,
		System:  listener.System,
		Created: timestamppb.New(listener.Created),
		Updated: timestamppb.New(listener.Updated),
	}
}

func (a *Adapter) mapListenerType(
	listenerType registryservicev1.ListenerType,
) (domain.ListenerType, error) {
	switch listenerType {
	case registryservicev1.ListenerType_LISTENER_TYPE_HTTP:
		return domain.ListenerTypeHTTP, nil
	case registryservicev1.ListenerType_LISTENER_TYPE_GRPC:
		return domain.ListenerTypeGRPC, nil
	default:
		return "", ErrInvalidType
	}
}

func (a *Adapter) mapListenerTypeToProto(
	listenerType domain.ListenerType,
) registryservicev1.ListenerType {
	switch listenerType {
	case domain.ListenerTypeHTTP:
		return registryservicev1.ListenerType_LISTENER_TYPE_HTTP
	case domain.ListenerTypeGRPC:
		return registryservicev1.ListenerType_LISTENER_TYPE_GRPC
	default:
		return registryservicev1.ListenerType_LISTENER_TYPE_UNSPECIFIED
	}
}
