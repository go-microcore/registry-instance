// Copyright (c) 2026 Microcore (https://microcore.dev)
// Licensed under the MIT License. See LICENSE file for details.

package cors_policies

import (
	"context"
	"fmt"
	"log/slog"
	"strings"

	"github.com/google/uuid"
	auditclient "go.microcore.dev/audit-sdk/client"
	"go.microcore.dev/controller-service/pkg/domain"
	"go.microcore.dev/controller-service/pkg/port/inbound/cors_policies"
	registryservicev1 "go.microcore.dev/registry-contract/gen/microcore/registry/service/v1"
	"google.golang.org/protobuf/types/known/emptypb"
	"google.golang.org/protobuf/types/known/timestamppb"
)

type (
	// AdapterConfig provides CORS policies gRPC adapter handler configuration.
	AdapterConfig struct {
		Logger      *slog.Logger
		Service     cors_policies.CORSPolicies
		AuditClient auditclient.Client
	}

	// Adapter handles CORS policies gRPC requests.
	Adapter struct {
		registryservicev1.UnimplementedCORSPoliciesServiceServer
		logger      *slog.Logger
		service     cors_policies.CORSPolicies
		auditClient auditclient.Client
	}
)

// NewAdapter creates a new instance of the adapter.
func NewAdapter(config *AdapterConfig) registryservicev1.CORSPoliciesServiceServer {
	return &Adapter{
		logger:      config.Logger,
		service:     config.Service,
		auditClient: config.AuditClient,
	}
}

// CreateCORSPolicy creates a new CORS policy from the request data.
func (a *Adapter) CreateCORSPolicy(
	ctx context.Context,
	req *registryservicev1.CreateCORSPolicyRequest,
) (*registryservicev1.CreateCORSPolicyResponse, error) {
	// Create audit metadata
	auditmd := map[string]any{
		"virtual_host_id":   req.GetVirtualHostId(),
		"allow_origins":     strings.Join(req.GetAllowOrigins(), ","),
		"allow_methods":     strings.Join(req.GetAllowMethods(), ","),
		"allow_headers":     strings.Join(req.GetAllowHeaders(), ","),
		"expose_headers":    strings.Join(req.GetExposeHeaders(), ","),
		"allow_credentials": req.GetAllowCredentials(),
		"max_age_seconds":   int(req.GetMaxAgeSeconds()),
	}

	// Parse virtual host ID
	virtualHostID, err := uuid.Parse(req.GetVirtualHostId())
	if err != nil {
		return nil, ErrInvalidVirtualHostID
	}

	// Create CORS policy
	policy, err := a.service.Create(
		ctx,
		cors_policies.CreateData{
			VirtualHostID:    virtualHostID,
			AllowOrigins:     req.GetAllowOrigins(),
			AllowMethods:     req.GetAllowMethods(),
			AllowHeaders:     req.GetAllowHeaders(),
			ExposeHeaders:    req.GetExposeHeaders(),
			AllowCredentials: req.GetAllowCredentials(),
			MaxAgeSeconds:    int(req.GetMaxAgeSeconds()),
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

		return nil, fmt.Errorf("create CORS policy: %w", err)
	}

	a.auditClient.Log(
		ctx,
		&auditclient.WriteData{
			Operation: nil,
			Actor:     nil,
			Metadata:  auditmd,
			Status:    auditclient.StatusSuccess,
			Result: map[string]any{
				"id": policy.ID.String(),
			},
		},
	)

	return &registryservicev1.CreateCORSPolicyResponse{
		CorsPolicy: a.mapCORSPolicy(policy),
	}, nil
}

// UpdateCORSPolicy updates a CORS policy by ID.
func (a *Adapter) UpdateCORSPolicy(
	ctx context.Context,
	req *registryservicev1.UpdateCORSPolicyRequest,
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

	data := cors_policies.UpdateData{}

	if len(req.GetData().GetAllowOrigins()) > 0 {
		allowOrigins := append([]string(nil), req.GetData().GetAllowOrigins()...)

		data.AllowOrigins = &allowOrigins
	}

	if len(req.GetData().GetAllowMethods()) > 0 {
		allowMethods := append([]string(nil), req.GetData().GetAllowMethods()...)

		data.AllowMethods = &allowMethods
	}

	if len(req.GetData().GetAllowHeaders()) > 0 {
		allowHeaders := append([]string(nil), req.GetData().GetAllowHeaders()...)

		data.AllowHeaders = &allowHeaders
	}

	if len(req.GetData().GetExposeHeaders()) > 0 {
		exposeHeaders := append([]string(nil), req.GetData().GetExposeHeaders()...)

		data.ExposeHeaders = &exposeHeaders
	}

	if req.GetData().AllowCredentials != nil {
		allowCredentials := req.GetData().GetAllowCredentials()

		data.AllowCredentials = &allowCredentials
	}

	if req.GetData().MaxAgeSeconds != nil {
		maxAgeSeconds := int(req.GetData().GetMaxAgeSeconds())

		data.MaxAgeSeconds = &maxAgeSeconds
	}

	if data.AllowOrigins != nil {
		auditmd["new_allow_origins"] = strings.Join(*data.AllowOrigins, ",")
	}

	if data.AllowMethods != nil {
		auditmd["new_allow_methods"] = strings.Join(*data.AllowMethods, ",")
	}

	if data.AllowHeaders != nil {
		auditmd["new_allow_headers"] = strings.Join(*data.AllowHeaders, ",")
	}

	if data.ExposeHeaders != nil {
		auditmd["new_expose_headers"] = strings.Join(*data.ExposeHeaders, ",")
	}

	if data.AllowCredentials != nil {
		auditmd["new_allow_credentials"] = *data.AllowCredentials
	}

	if data.MaxAgeSeconds != nil {
		auditmd["new_max_age_seconds"] = *data.MaxAgeSeconds
	}

	// Update CORS policy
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

		return nil, fmt.Errorf("update CORS policy: %w", err)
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

// SearchCORSPolicy returns CORS policies matching the provided filters.
func (a *Adapter) SearchCORSPolicy(
	ctx context.Context,
	req *registryservicev1.SearchCORSPolicyRequest,
) (*registryservicev1.SearchCORSPolicyResponse, error) {
	// Parse IDs
	data := cors_policies.SearchData{
		ID:            make([]uuid.UUID, 0, len(req.GetId())),
		VirtualHostID: make([]uuid.UUID, 0, len(req.GetVirtualHostId())),
	}

	for _, value := range req.GetId() {
		id, err := uuid.Parse(value)
		if err != nil {
			return nil, ErrInvalidID
		}

		data.ID = append(data.ID, id)
	}

	for _, value := range req.GetVirtualHostId() {
		virtualHostID, err := uuid.Parse(value)
		if err != nil {
			return nil, ErrInvalidVirtualHostID
		}

		data.VirtualHostID = append(data.VirtualHostID, virtualHostID)
	}

	// Search CORS policies
	policies, err := a.service.Search(ctx, data)
	if err != nil {
		return nil, fmt.Errorf("search CORS policies: %w", err)
	}

	// Make response
	response := &registryservicev1.SearchCORSPolicyResponse{
		CorsPolicies: make([]*registryservicev1.CORSPolicy, 0, len(policies)),
	}

	for i := range policies {
		response.CorsPolicies = append(
			response.CorsPolicies,
			a.mapCORSPolicy(&policies[i]),
		)
	}

	return response, nil
}

// DeleteCORSPolicy deletes a CORS policy by ID.
func (a *Adapter) DeleteCORSPolicy(
	ctx context.Context,
	req *registryservicev1.DeleteCORSPolicyRequest,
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

	// Delete CORS policy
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

		return nil, fmt.Errorf("delete CORS policy: %w", err)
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

func (a *Adapter) mapCORSPolicy(
	policy *domain.CORSPolicy,
) *registryservicev1.CORSPolicy {
	return &registryservicev1.CORSPolicy{
		Id:               policy.ID.String(),
		VirtualHost:      a.mapVirtualHost(&policy.VirtualHost),
		AllowOrigins:     policy.AllowOrigins,
		AllowMethods:     policy.AllowMethods,
		AllowHeaders:     policy.AllowHeaders,
		ExposeHeaders:    policy.ExposeHeaders,
		AllowCredentials: policy.AllowCredentials,
		MaxAgeSeconds:    int32(policy.MaxAgeSeconds),
		Created:          timestamppb.New(policy.Created),
		Updated:          timestamppb.New(policy.Updated),
	}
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
