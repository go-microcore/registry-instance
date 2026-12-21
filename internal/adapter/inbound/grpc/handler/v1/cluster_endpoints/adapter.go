// Copyright (c) 2026 Microcore (https://microcore.dev)
// Licensed under the MIT License. See LICENSE file for details.

package cluster_endpoints

import (
	"context"
	"fmt"
	"log/slog"

	"github.com/google/uuid"
	auditclient "go.microcore.dev/audit-sdk/client"
	"go.microcore.dev/controller-service/pkg/domain"
	"go.microcore.dev/controller-service/pkg/port/inbound/cluster_endpoints"
	registryservicev1 "go.microcore.dev/registry-contract/gen/microcore/registry/service/v1"
	"google.golang.org/protobuf/types/known/emptypb"
	"google.golang.org/protobuf/types/known/timestamppb"
)

type (
	// AdapterConfig provides cluster endpoints gRPC adapter handler configuration.
	AdapterConfig struct {
		Logger      *slog.Logger
		Service     cluster_endpoints.ClusterEndpoints
		AuditClient auditclient.Client
	}

	// Adapter handles cluster endpoints gRPC requests.
	Adapter struct {
		registryservicev1.UnimplementedClusterEndpointsServiceServer
		logger      *slog.Logger
		service     cluster_endpoints.ClusterEndpoints
		auditClient auditclient.Client
	}
)

// NewAdapter creates a new instance of the adapter.
func NewAdapter(config *AdapterConfig) registryservicev1.ClusterEndpointsServiceServer {
	return &Adapter{
		logger:      config.Logger,
		service:     config.Service,
		auditClient: config.AuditClient,
	}
}

// CreateClusterEndpoint creates a new cluster endpoint from the request data.
func (a *Adapter) CreateClusterEndpoint(
	ctx context.Context,
	req *registryservicev1.CreateClusterEndpointRequest,
) (*registryservicev1.CreateClusterEndpointResponse, error) {
	// Create audit metadata
	auditmd := map[string]any{
		"cluster_id": req.GetClusterId(),
		"address":    req.GetAddress(),
		"port":       req.GetPort(),
	}

	// Parse cluster ID
	clusterID, err := uuid.Parse(req.GetClusterId())
	if err != nil {
		return nil, ErrInvalidClusterID
	}

	// Create cluster endpoint
	endpoint, err := a.service.Create(
		ctx,
		cluster_endpoints.CreateData{
			ClusterID: clusterID,
			Address:   req.GetAddress(),
			Port:      req.GetPort(),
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

		return nil, fmt.Errorf("create cluster endpoint: %w", err)
	}

	a.auditClient.Log(
		ctx,
		&auditclient.WriteData{
			Operation: nil,
			Actor:     nil,
			Metadata:  auditmd,
			Status:    auditclient.StatusSuccess,
			Result: map[string]any{
				"id": endpoint.ID.String(),
			},
		},
	)

	return &registryservicev1.CreateClusterEndpointResponse{
		ClusterEndpoint: a.mapClusterEndpoint(endpoint),
	}, nil
}

// UpdateClusterEndpoint updates a cluster endpoint by ID.
func (a *Adapter) UpdateClusterEndpoint(
	ctx context.Context,
	req *registryservicev1.UpdateClusterEndpointRequest,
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

	data := cluster_endpoints.UpdateData{}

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

	// Update cluster endpoint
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

		return nil, fmt.Errorf("update cluster endpoint: %w", err)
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

// SearchClusterEndpoint returns cluster endpoints matching the provided filters.
func (a *Adapter) SearchClusterEndpoint(
	ctx context.Context,
	req *registryservicev1.SearchClusterEndpointRequest,
) (*registryservicev1.SearchClusterEndpointResponse, error) {
	// Parse IDs
	data := cluster_endpoints.SearchData{
		ID:        make([]uuid.UUID, 0, len(req.GetId())),
		ClusterID: make([]uuid.UUID, 0, len(req.GetClusterId())),
		Address:   req.GetAddress(),
		Port:      req.GetPort(),
	}

	for _, value := range req.GetId() {
		id, err := uuid.Parse(value)
		if err != nil {
			return nil, ErrInvalidID
		}

		data.ID = append(data.ID, id)
	}

	for _, value := range req.GetClusterId() {
		clusterID, err := uuid.Parse(value)
		if err != nil {
			return nil, ErrInvalidClusterID
		}

		data.ClusterID = append(data.ClusterID, clusterID)
	}

	// Search cluster endpoints
	endpoints, err := a.service.Search(ctx, data)
	if err != nil {
		return nil, fmt.Errorf("search cluster endpoints: %w", err)
	}

	// Make response
	response := &registryservicev1.SearchClusterEndpointResponse{
		ClusterEndpoints: make([]*registryservicev1.ClusterEndpoint, 0, len(endpoints)),
	}

	for i := range endpoints {
		response.ClusterEndpoints = append(
			response.ClusterEndpoints,
			a.mapClusterEndpoint(&endpoints[i]),
		)
	}

	return response, nil
}

// DeleteClusterEndpoint deletes a cluster endpoint by ID.
func (a *Adapter) DeleteClusterEndpoint(
	ctx context.Context,
	req *registryservicev1.DeleteClusterEndpointRequest,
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

	// Delete cluster endpoint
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

		return nil, fmt.Errorf("delete cluster endpoint: %w", err)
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

func (a *Adapter) mapClusterEndpoint(
	endpoint *domain.ClusterEndpoint,
) *registryservicev1.ClusterEndpoint {
	return &registryservicev1.ClusterEndpoint{
		Id:      endpoint.ID.String(),
		Cluster: a.mapCluster(&endpoint.Cluster),
		Address: endpoint.Address,
		Port:    endpoint.Port,
		Created: timestamppb.New(endpoint.Created),
		Updated: timestamppb.New(endpoint.Updated),
	}
}

func (a *Adapter) mapCluster(
	cluster *domain.Cluster,
) *registryservicev1.Cluster {
	return &registryservicev1.Cluster{
		Id:               cluster.ID.String(),
		DiscoveryType:    a.mapDiscoveryTypeToProto(cluster.DiscoveryType),
		Protocol:         a.mapProtocolToProto(cluster.Protocol),
		LbPolicy:         a.mapLBPolicyToProto(cluster.LBPolicy),
		ConnectTimeoutMs: cluster.ConnectTimeoutMS,
		Created:          timestamppb.New(cluster.Created),
		Updated:          timestamppb.New(cluster.Updated),
	}
}

func (a *Adapter) mapDiscoveryTypeToProto(
	value domain.ClusterDiscoveryType,
) registryservicev1.ClusterDiscoveryType {
	switch value {
	case domain.ClusterDiscoveryTypeStatic:
		return registryservicev1.ClusterDiscoveryType_CLUSTER_DISCOVERY_TYPE_STATIC
	case domain.ClusterDiscoveryTypeStrictDNS:
		return registryservicev1.ClusterDiscoveryType_CLUSTER_DISCOVERY_TYPE_STRICT_DNS
	default:
		return registryservicev1.ClusterDiscoveryType_CLUSTER_DISCOVERY_TYPE_UNSPECIFIED
	}
}

func (a *Adapter) mapProtocolToProto(
	value domain.ClusterProtocol,
) registryservicev1.ClusterProtocol {
	switch value {
	case domain.ClusterProtocolHTTP1:
		return registryservicev1.ClusterProtocol_CLUSTER_PROTOCOL_HTTP1
	case domain.ClusterProtocolHTTP2:
		return registryservicev1.ClusterProtocol_CLUSTER_PROTOCOL_HTTP2
	default:
		return registryservicev1.ClusterProtocol_CLUSTER_PROTOCOL_UNSPECIFIED
	}
}

func (a *Adapter) mapLBPolicyToProto(
	value domain.ClusterLBPolicy,
) registryservicev1.ClusterLBPolicy {
	switch value {
	case domain.ClusterLBPolicyRoundRobin:
		return registryservicev1.ClusterLBPolicy_CLUSTER_LB_POLICY_ROUND_ROBIN
	default:
		return registryservicev1.ClusterLBPolicy_CLUSTER_LB_POLICY_UNSPECIFIED
	}
}
