// Copyright (c) 2026 Microcore (https://microcore.dev)
// Licensed under the MIT License. See LICENSE file for details.

package clusters

import (
	"context"
	"fmt"
	"log/slog"

	"github.com/google/uuid"
	auditclient "go.microcore.dev/audit-sdk/client"
	"go.microcore.dev/controller-service/pkg/domain"
	"go.microcore.dev/controller-service/pkg/port/inbound/clusters"
	registryservicev1 "go.microcore.dev/registry-contract/gen/microcore/registry/service/v1"
	"google.golang.org/protobuf/types/known/emptypb"
	"google.golang.org/protobuf/types/known/timestamppb"
)

type (
	// AdapterConfig provides clusters gRPC adapter handler configuration.
	AdapterConfig struct {
		Logger      *slog.Logger
		Service     clusters.Clusters
		AuditClient auditclient.Client
	}

	// Adapter handles clusters gRPC requests.
	Adapter struct {
		registryservicev1.UnimplementedClustersServiceServer
		logger      *slog.Logger
		service     clusters.Clusters
		auditClient auditclient.Client
	}
)

// NewAdapter creates a new instance of the adapter.
func NewAdapter(config *AdapterConfig) registryservicev1.ClustersServiceServer {
	return &Adapter{
		logger:      config.Logger,
		service:     config.Service,
		auditClient: config.AuditClient,
	}
}

// CreateCluster creates a new cluster from the request data.
func (a *Adapter) CreateCluster(
	ctx context.Context,
	req *registryservicev1.CreateClusterRequest,
) (*registryservicev1.CreateClusterResponse, error) {
	discoveryType, err := a.mapDiscoveryType(req.GetDiscoveryType())
	if err != nil {
		return nil, fmt.Errorf("map cluster discovery type: %w", err)
	}

	protocol, err := a.mapProtocol(req.GetProtocol())
	if err != nil {
		return nil, fmt.Errorf("map cluster protocol: %w", err)
	}

	lbPolicy, err := a.mapLBPolicy(req.GetLbPolicy())
	if err != nil {
		return nil, fmt.Errorf("map cluster load balancing policy: %w", err)
	}

	// Create audit metadata
	auditmd := map[string]any{
		"discovery_type":     string(discoveryType),
		"protocol":           string(protocol),
		"lb_policy":          string(lbPolicy),
		"connect_timeout_ms": req.GetConnectTimeoutMs(),
	}

	// Create cluster
	cluster, err := a.service.Create(
		ctx,
		clusters.CreateData{
			DiscoveryType:    discoveryType,
			Protocol:         protocol,
			LBPolicy:         lbPolicy,
			ConnectTimeoutMS: req.GetConnectTimeoutMs(),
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

		return nil, fmt.Errorf("create cluster: %w", err)
	}

	a.auditClient.Log(
		ctx,
		&auditclient.WriteData{
			Operation: nil,
			Actor:     nil,
			Metadata:  auditmd,
			Status:    auditclient.StatusSuccess,
			Result: map[string]any{
				"id": cluster.ID.String(),
			},
		},
	)

	return &registryservicev1.CreateClusterResponse{
		Cluster: a.mapCluster(cluster),
	}, nil
}

// UpdateCluster updates a cluster by ID.
func (a *Adapter) UpdateCluster(
	ctx context.Context,
	req *registryservicev1.UpdateClusterRequest,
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

	data := clusters.UpdateData{}

	if req.GetData().DiscoveryType != nil {
		discoveryType, err := a.mapDiscoveryType(req.GetData().GetDiscoveryType())
		if err != nil {
			return nil, fmt.Errorf("map cluster discovery type: %w", err)
		}

		data.DiscoveryType = &discoveryType
	}

	if req.GetData().Protocol != nil {
		protocol, err := a.mapProtocol(req.GetData().GetProtocol())
		if err != nil {
			return nil, fmt.Errorf("map cluster protocol: %w", err)
		}

		data.Protocol = &protocol
	}

	if req.GetData().LbPolicy != nil {
		lbPolicy, err := a.mapLBPolicy(req.GetData().GetLbPolicy())
		if err != nil {
			return nil, fmt.Errorf("map cluster load balancing policy: %w", err)
		}

		data.LBPolicy = &lbPolicy
	}

	if req.GetData().ConnectTimeoutMs != nil {
		connectTimeoutMS := req.GetData().GetConnectTimeoutMs()

		data.ConnectTimeoutMS = &connectTimeoutMS
	}

	if data.DiscoveryType != nil {
		auditmd["new_discovery_type"] = string(*data.DiscoveryType)
	}

	if data.Protocol != nil {
		auditmd["new_protocol"] = string(*data.Protocol)
	}

	if data.LBPolicy != nil {
		auditmd["new_lb_policy"] = string(*data.LBPolicy)
	}

	if data.ConnectTimeoutMS != nil {
		auditmd["new_connect_timeout_ms"] = *data.ConnectTimeoutMS
	}

	// Update cluster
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

		return nil, fmt.Errorf("update cluster: %w", err)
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

// SearchCluster returns clusters matching the provided filters.
func (a *Adapter) SearchCluster(
	ctx context.Context,
	req *registryservicev1.SearchClusterRequest,
) (*registryservicev1.SearchClusterResponse, error) {
	// Parse IDs
	data := clusters.SearchData{
		ID:            make([]uuid.UUID, 0, len(req.GetId())),
		DiscoveryType: make([]domain.ClusterDiscoveryType, 0, len(req.GetDiscoveryType())),
		Protocol:      make([]domain.ClusterProtocol, 0, len(req.GetProtocol())),
		LBPolicy:      make([]domain.ClusterLBPolicy, 0, len(req.GetLbPolicy())),
	}

	for _, value := range req.GetId() {
		id, err := uuid.Parse(value)
		if err != nil {
			return nil, ErrInvalidID
		}

		data.ID = append(data.ID, id)
	}

	for _, value := range req.GetDiscoveryType() {
		discoveryType, err := a.mapDiscoveryType(value)
		if err != nil {
			return nil, fmt.Errorf("map cluster discovery type: %w", err)
		}

		data.DiscoveryType = append(data.DiscoveryType, discoveryType)
	}

	for _, value := range req.GetProtocol() {
		protocol, err := a.mapProtocol(value)
		if err != nil {
			return nil, fmt.Errorf("map cluster protocol: %w", err)
		}

		data.Protocol = append(data.Protocol, protocol)
	}

	for _, value := range req.GetLbPolicy() {
		lbPolicy, err := a.mapLBPolicy(value)
		if err != nil {
			return nil, fmt.Errorf("map cluster load balancing policy: %w", err)
		}

		data.LBPolicy = append(data.LBPolicy, lbPolicy)
	}

	// Search clusters
	clusterList, err := a.service.Search(ctx, data)
	if err != nil {
		return nil, fmt.Errorf("search clusters: %w", err)
	}

	// Make response
	response := &registryservicev1.SearchClusterResponse{
		Clusters: make([]*registryservicev1.Cluster, 0, len(clusterList)),
	}

	for i := range clusterList {
		response.Clusters = append(
			response.Clusters,
			a.mapCluster(&clusterList[i]),
		)
	}

	return response, nil
}

// DeleteCluster deletes a cluster by ID.
func (a *Adapter) DeleteCluster(
	ctx context.Context,
	req *registryservicev1.DeleteClusterRequest,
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

	// Delete cluster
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

		return nil, fmt.Errorf("delete cluster: %w", err)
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

func (a *Adapter) mapDiscoveryType(
	value registryservicev1.ClusterDiscoveryType,
) (domain.ClusterDiscoveryType, error) {
	switch value {
	case registryservicev1.ClusterDiscoveryType_CLUSTER_DISCOVERY_TYPE_STATIC:
		return domain.ClusterDiscoveryTypeStatic, nil
	case registryservicev1.ClusterDiscoveryType_CLUSTER_DISCOVERY_TYPE_STRICT_DNS:
		return domain.ClusterDiscoveryTypeStrictDNS, nil
	default:
		return "", ErrInvalidDiscoveryType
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

func (a *Adapter) mapProtocol(
	value registryservicev1.ClusterProtocol,
) (domain.ClusterProtocol, error) {
	switch value {
	case registryservicev1.ClusterProtocol_CLUSTER_PROTOCOL_HTTP1:
		return domain.ClusterProtocolHTTP1, nil
	case registryservicev1.ClusterProtocol_CLUSTER_PROTOCOL_HTTP2:
		return domain.ClusterProtocolHTTP2, nil
	default:
		return "", ErrInvalidProtocol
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

func (a *Adapter) mapLBPolicy(
	value registryservicev1.ClusterLBPolicy,
) (domain.ClusterLBPolicy, error) {
	switch value {
	case registryservicev1.ClusterLBPolicy_CLUSTER_LB_POLICY_ROUND_ROBIN:
		return domain.ClusterLBPolicyRoundRobin, nil
	default:
		return "", ErrInvalidLBPolicy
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
