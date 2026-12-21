// Copyright (c) 2026 Microcore (https://microcore.dev)
// Licensed under the MIT License. See LICENSE file for details.

package tls_profiles

import (
	"context"
	"fmt"
	"log/slog"

	"github.com/google/uuid"
	auditclient "go.microcore.dev/audit-sdk/client"
	"go.microcore.dev/controller-service/pkg/domain"
	"go.microcore.dev/controller-service/pkg/port/inbound/tls_profiles"
	registryservicev1 "go.microcore.dev/registry-contract/gen/microcore/registry/service/v1"
	"google.golang.org/protobuf/types/known/emptypb"
	"google.golang.org/protobuf/types/known/timestamppb"
)

type (
	// AdapterConfig provides TLS profiles gRPC adapter handler configuration.
	AdapterConfig struct {
		Logger      *slog.Logger
		Service     tls_profiles.TLSProfiles
		AuditClient auditclient.Client
	}

	// Adapter handles TLS profiles gRPC requests.
	Adapter struct {
		registryservicev1.UnimplementedTLSProfilesServiceServer
		logger      *slog.Logger
		service     tls_profiles.TLSProfiles
		auditClient auditclient.Client
	}
)

// NewAdapter creates a new instance of the adapter.
func NewAdapter(config *AdapterConfig) registryservicev1.TLSProfilesServiceServer {
	return &Adapter{
		logger:      config.Logger,
		service:     config.Service,
		auditClient: config.AuditClient,
	}
}

// CreateTLSProfile creates a new TLS profile from the request data.
func (a *Adapter) CreateTLSProfile(
	ctx context.Context,
	req *registryservicev1.CreateTLSProfileRequest,
) (*registryservicev1.CreateTLSProfileResponse, error) {
	// Parse listener ID
	listenerID, err := uuid.Parse(req.GetListenerId())
	if err != nil {
		return nil, ErrInvalidListenerID
	}

	// Create audit metadata
	auditmd := map[string]any{
		"listener_id": listenerID.String(),
		"address":     req.GetAddress(),
		"port":        req.GetPort(),
	}

	// Create TLS profile
	result, err := a.service.Create(
		ctx,
		tls_profiles.CreateData{
			ListenerID: listenerID,
			Address:    req.GetAddress(),
			Port:       req.GetPort(),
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

		return nil, fmt.Errorf("create TLS profile: %w", err)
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

	return &registryservicev1.CreateTLSProfileResponse{
		TlsProfile: a.mapTLSProfile(result),
	}, nil
}

// UpdateTLSProfile updates a TLS profile by ID.
func (a *Adapter) UpdateTLSProfile(
	ctx context.Context,
	req *registryservicev1.UpdateTLSProfileRequest,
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
		return nil, ErrMissingData
	}

	data := tls_profiles.UpdateData{}

	if req.GetData().Address != nil {
		address := req.GetData().GetAddress()

		data.Address = &address
	}

	if req.GetData().Port != nil {
		port := req.GetData().GetPort()

		data.Port = &port
	}

	if data.Address != nil {
		auditmd["new_address"] = *data.Address
	}

	if data.Port != nil {
		auditmd["new_port"] = *data.Port
	}

	// Update TLS profile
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

		return nil, fmt.Errorf("update TLS profile: %w", err)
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

// SearchTLSProfile returns TLS profiles matching the provided filters.
func (a *Adapter) SearchTLSProfile(
	ctx context.Context,
	req *registryservicev1.SearchTLSProfileRequest,
) (*registryservicev1.SearchTLSProfileResponse, error) {
	// Parse IDs
	id := make([]uuid.UUID, len(req.GetId()))
	for i, value := range req.GetId() {
		v, err := uuid.Parse(value)
		if err != nil {
			return nil, ErrInvalidID
		}

		id[i] = v
	}

	// Parse listener IDs
	listenerID := make([]uuid.UUID, len(req.GetListenerId()))
	for i, value := range req.GetListenerId() {
		v, err := uuid.Parse(value)
		if err != nil {
			return nil, ErrInvalidListenerID
		}

		listenerID[i] = v
	}

	// Search TLS profiles
	results, err := a.service.Search(
		ctx,
		tls_profiles.SearchData{
			ID:         id,
			ListenerID: listenerID,
			Address:    req.GetAddress(),
			Port:       req.GetPort(),
		},
	)
	if err != nil {
		return nil, fmt.Errorf("search TLS profiles: %w", err)
	}

	// Make response
	response := make([]*registryservicev1.TLSProfile, len(results))
	for i := range results {
		response[i] = a.mapTLSProfile(&results[i])
	}

	return &registryservicev1.SearchTLSProfileResponse{
		TlsProfiles: response,
	}, nil
}

// DeleteTLSProfile deletes a TLS profile by ID.
func (a *Adapter) DeleteTLSProfile(
	ctx context.Context,
	req *registryservicev1.DeleteTLSProfileRequest,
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

	// Delete TLS profile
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

		return nil, fmt.Errorf("delete TLS profile: %w", err)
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

func (a *Adapter) mapTLSProfile(
	profile *domain.TLSProfile,
) *registryservicev1.TLSProfile {
	return &registryservicev1.TLSProfile{
		Id:       profile.ID.String(),
		Listener: a.mapListener(&profile.Listener),
		Address:  profile.Address,
		Port:     profile.Port,
		Created:  timestamppb.New(profile.Created),
		Updated:  timestamppb.New(profile.Updated),
	}
}

func (a *Adapter) mapListener(
	listener *domain.Listener,
) *registryservicev1.Listener {
	return &registryservicev1.Listener{
		Id:      listener.ID.String(),
		Type:    a.mapListenerType(listener.Type),
		Address: listener.Address,
		Port:    listener.Port,
		System:  listener.System,
		Created: timestamppb.New(listener.Created),
		Updated: timestamppb.New(listener.Updated),
	}
}

func (a *Adapter) mapListenerType(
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
