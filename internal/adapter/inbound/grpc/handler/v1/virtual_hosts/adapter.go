// Copyright (c) 2026 Microcore (https://microcore.dev)
// Licensed under the MIT License. See LICENSE file for details.

package virtual_hosts

import (
	"context"
	"fmt"
	"log/slog"
	"strings"

	"github.com/google/uuid"
	auditclient "go.microcore.dev/audit-sdk/client"
	"go.microcore.dev/controller-service/pkg/domain"
	"go.microcore.dev/controller-service/pkg/port/inbound/virtual_hosts"
	registryservicev1 "go.microcore.dev/registry-contract/gen/microcore/registry/service/v1"
	"google.golang.org/protobuf/types/known/emptypb"
	"google.golang.org/protobuf/types/known/timestamppb"
)

type (
	// AdapterConfig provides virtual hosts gRPC adapter handler configuration.
	AdapterConfig struct {
		Logger      *slog.Logger
		Service     virtual_hosts.VirtualHosts
		AuditClient auditclient.Client
	}

	// Adapter handles virtual hosts gRPC requests.
	Adapter struct {
		registryservicev1.UnimplementedVirtualHostsServiceServer
		logger      *slog.Logger
		service     virtual_hosts.VirtualHosts
		auditClient auditclient.Client
	}
)

// NewAdapter creates a new instance of the adapter.
func NewAdapter(config *AdapterConfig) registryservicev1.VirtualHostsServiceServer {
	return &Adapter{
		logger:      config.Logger,
		service:     config.Service,
		auditClient: config.AuditClient,
	}
}

// CreateVirtualHost creates a new virtual host from the request data.
func (a *Adapter) CreateVirtualHost(
	ctx context.Context,
	req *registryservicev1.CreateVirtualHostRequest,
) (*registryservicev1.CreateVirtualHostResponse, error) {
	// Parse listener ID
	listenerID, err := uuid.Parse(req.GetListenerId())
	if err != nil {
		return nil, ErrInvalidListenerID
	}

	// Create audit metadata
	auditmd := map[string]any{
		"listener_id": listenerID.String(),
		"domains":     strings.Join(req.GetDomains(), ","),
		"system":      req.GetSystem(),
	}

	// Create virtual host
	virtualHost, err := a.service.Create(
		ctx,
		virtual_hosts.CreateData{
			ListenerID: listenerID,
			Domains:    req.GetDomains(),
			System:     req.GetSystem(),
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

		return nil, fmt.Errorf("create virtual host: %w", err)
	}

	a.auditClient.Log(
		ctx,
		&auditclient.WriteData{
			Operation: nil,
			Actor:     nil,
			Metadata:  auditmd,
			Status:    auditclient.StatusSuccess,
			Result: map[string]any{
				"id": virtualHost.ID.String(),
			},
		},
	)

	return &registryservicev1.CreateVirtualHostResponse{
		VirtualHost: a.mapVirtualHost(virtualHost),
	}, nil
}

// UpdateVirtualHost updates a virtual host by ID.
func (a *Adapter) UpdateVirtualHost(
	ctx context.Context,
	req *registryservicev1.UpdateVirtualHostRequest,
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

	data := virtual_hosts.UpdateData{}

	// Repeated protobuf fields do not preserve presence.
	// An empty list cannot be distinguished from an omitted field.
	if len(req.GetData().GetDomains()) > 0 {
		domains := append([]string(nil), req.GetData().GetDomains()...)

		data.Domains = &domains
	}

	if data.Domains != nil {
		auditmd["new_domains"] = strings.Join(*data.Domains, ",")
	}

	// Update virtual host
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

		return nil, fmt.Errorf("update virtual host: %w", err)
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

// SearchVirtualHosts returns virtual hosts matching the provided filters.
func (a *Adapter) SearchVirtualHosts(
	ctx context.Context,
	req *registryservicev1.SearchVirtualHostsRequest,
) (*registryservicev1.SearchVirtualHostsResponse, error) {
	// Parse IDs
	data := virtual_hosts.SearchData{
		ID:         make([]uuid.UUID, 0, len(req.GetId())),
		ListenerID: make([]uuid.UUID, 0, len(req.GetListenerId())),
		Domains:    req.GetDomains(),
	}

	for _, value := range req.GetId() {
		id, err := uuid.Parse(value)
		if err != nil {
			return nil, ErrInvalidID
		}

		data.ID = append(data.ID, id)
	}

	for _, value := range req.GetListenerId() {
		listenerID, err := uuid.Parse(value)
		if err != nil {
			return nil, ErrInvalidListenerID
		}

		data.ListenerID = append(data.ListenerID, listenerID)
	}

	if req.System != nil {
		system := req.GetSystem()

		data.System = &system
	}

	// Search virtual hosts
	virtualHosts, err := a.service.Search(ctx, data)
	if err != nil {
		return nil, fmt.Errorf("search virtual hosts: %w", err)
	}

	// Make response
	response := &registryservicev1.SearchVirtualHostsResponse{
		VirtualHosts: make([]*registryservicev1.VirtualHost, 0, len(virtualHosts)),
	}

	for i := range virtualHosts {
		response.VirtualHosts = append(
			response.VirtualHosts,
			a.mapVirtualHost(&virtualHosts[i]),
		)
	}

	return response, nil
}

// DeleteVirtualHost deletes a virtual host by ID.
func (a *Adapter) DeleteVirtualHost(
	ctx context.Context,
	req *registryservicev1.DeleteVirtualHostRequest,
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

	// Delete virtual host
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

		return nil, fmt.Errorf("delete virtual host: %w", err)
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

func (a *Adapter) mapVirtualHost(
	virtualHost *domain.VirtualHost,
) *registryservicev1.VirtualHost {
	return &registryservicev1.VirtualHost{
		Id:       virtualHost.ID.String(),
		Listener: a.mapListener(&virtualHost.Listener),
		Domains:  virtualHost.Domains,
		System:   virtualHost.System,
		Created:  timestamppb.New(virtualHost.Created),
		Updated:  timestamppb.New(virtualHost.Updated),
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
