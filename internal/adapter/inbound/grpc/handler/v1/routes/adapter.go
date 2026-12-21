// Copyright (c) 2026 Microcore (https://microcore.dev)
// Licensed under the MIT License. See LICENSE file for details.

package routes

import (
	"context"
	"fmt"
	"log/slog"

	"github.com/google/uuid"
	auditclient "go.microcore.dev/audit-sdk/client"
	"go.microcore.dev/controller-service/pkg/domain"
	"go.microcore.dev/controller-service/pkg/port/inbound/routes"
	registryservicev1 "go.microcore.dev/registry-contract/gen/microcore/registry/service/v1"
	"google.golang.org/protobuf/types/known/emptypb"
	"google.golang.org/protobuf/types/known/timestamppb"
)

type (
	// AdapterConfig provides routes gRPC adapter handler configuration.
	AdapterConfig struct {
		Logger      *slog.Logger
		Service     routes.Routes
		AuditClient auditclient.Client
	}

	// Adapter handles routes gRPC requests.
	Adapter struct {
		registryservicev1.UnimplementedRoutesServiceServer
		logger      *slog.Logger
		service     routes.Routes
		auditClient auditclient.Client
	}
)

// NewAdapter creates a new instance of the adapter.
func NewAdapter(config *AdapterConfig) registryservicev1.RoutesServiceServer {
	return &Adapter{
		logger:      config.Logger,
		service:     config.Service,
		auditClient: config.AuditClient,
	}
}

// CreateRoute creates a new route from the request data.
func (a *Adapter) CreateRoute(
	ctx context.Context,
	req *registryservicev1.CreateRouteRequest,
) (*registryservicev1.CreateRouteResponse, error) {
	// Parse virtual host ID
	virtualHostID, err := uuid.Parse(req.GetVirtualHostId())
	if err != nil {
		return nil, ErrInvalidVirtualHostID
	}

	// Parse cluster ID
	clusterID, err := uuid.Parse(req.GetClusterId())
	if err != nil {
		return nil, ErrInvalidClusterID
	}

	// Map path match type
	pathMatchType, err := mapPathMatchType(req.GetPathMatchType())
	if err != nil {
		return nil, err
	}

	// Create audit metadata
	auditmd := map[string]any{
		"virtual_host_id":  virtualHostID.String(),
		"cluster_id":       clusterID.String(),
		"path_match_type":  string(pathMatchType),
		"path_match_value": req.GetPathMatchValue(),
		"timeout_ms":       req.GetTimeoutMs(),
	}

	// Create route
	route, err := a.service.Create(
		ctx,
		routes.CreateData{
			VirtualHostID:  virtualHostID,
			ClusterID:      clusterID,
			PathMatchType:  pathMatchType,
			PathMatchValue: req.GetPathMatchValue(),
			TimeoutMS:      req.GetTimeoutMs(),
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

		return nil, fmt.Errorf("create route: %w", err)
	}

	a.auditClient.Log(
		ctx,
		&auditclient.WriteData{
			Operation: nil,
			Actor:     nil,
			Metadata:  auditmd,
			Status:    auditclient.StatusSuccess,
			Result: map[string]any{
				"id": route.ID.String(),
			},
		},
	)

	return &registryservicev1.CreateRouteResponse{
		Route: mapRoute(route),
	}, nil
}

// UpdateRoute updates a route by ID.
func (a *Adapter) UpdateRoute(
	ctx context.Context,
	req *registryservicev1.UpdateRouteRequest,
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

	data := routes.UpdateData{}

	if req.GetData().VirtualHostId != nil {
		virtualHostID, err := uuid.Parse(req.GetData().GetVirtualHostId())
		if err != nil {
			return nil, ErrInvalidVirtualHostID
		}

		data.VirtualHostID = &virtualHostID
	}

	if req.GetData().ClusterId != nil {
		clusterID, err := uuid.Parse(req.GetData().GetClusterId())
		if err != nil {
			return nil, ErrInvalidClusterID
		}

		data.ClusterID = &clusterID
	}

	if req.GetData().PathMatchType != nil {
		pathMatchType, err := mapPathMatchType(req.GetData().GetPathMatchType())
		if err != nil {
			return nil, err
		}

		data.PathMatchType = &pathMatchType
	}

	if req.GetData().PathMatchValue != nil {
		value := req.GetData().GetPathMatchValue()

		data.PathMatchValue = &value
	}

	if req.GetData().TimeoutMs != nil {
		timeoutMS := req.GetData().GetTimeoutMs()

		data.TimeoutMS = &timeoutMS
	}

	if data.VirtualHostID != nil {
		auditmd["new_virtual_host_id"] = data.VirtualHostID.String()
	}

	if data.ClusterID != nil {
		auditmd["new_cluster_id"] = data.ClusterID.String()
	}

	if data.PathMatchType != nil {
		auditmd["new_path_match_type"] = string(*data.PathMatchType)
	}

	if data.PathMatchValue != nil {
		auditmd["new_path_match_value"] = *data.PathMatchValue
	}

	if data.TimeoutMS != nil {
		auditmd["new_timeout_ms"] = *data.TimeoutMS
	}

	// Update route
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

		return nil, fmt.Errorf("update route: %w", err)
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

// SearchRoute returns routes matching the provided filters.
func (a *Adapter) SearchRoute(
	ctx context.Context,
	req *registryservicev1.SearchRouteRequest,
) (*registryservicev1.SearchRouteResponse, error) {
	// Get data
	var data routes.SearchData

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

	for _, value := range req.GetClusterId() {
		clusterID, err := uuid.Parse(value)
		if err != nil {
			return nil, ErrInvalidClusterID
		}

		data.ClusterID = append(data.ClusterID, clusterID)
	}

	for _, value := range req.GetPathMatchType() {
		pathMatchType, err := mapPathMatchType(value)
		if err != nil {
			return nil, err
		}

		data.PathMatchType = append(data.PathMatchType, pathMatchType)
	}

	data.PathMatchValue = req.GetPathMatchValue()
	data.TimeoutMS = req.GetTimeoutMs()

	// Search routes
	found, err := a.service.Search(ctx, data)
	if err != nil {
		return nil, fmt.Errorf("search routes: %w", err)
	}

	// Make response
	response := &registryservicev1.SearchRouteResponse{
		Routes: make([]*registryservicev1.Route, 0, len(found)),
	}

	for i := range found {
		response.Routes = append(
			response.Routes,
			mapRoute(&found[i]),
		)
	}

	return response, nil
}

// DeleteRoute deletes a route by ID.
func (a *Adapter) DeleteRoute(
	ctx context.Context,
	req *registryservicev1.DeleteRouteRequest,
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

	// Delete route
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

		return nil, fmt.Errorf("delete route: %w", err)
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

func mapRoute(value *domain.Route) *registryservicev1.Route {
	if value == nil {
		return nil
	}

	return &registryservicev1.Route{
		Id:             value.ID.String(),
		VirtualHost:    mapVirtualHost(&value.VirtualHost),
		Cluster:        mapCluster(&value.Cluster),
		PathMatchType:  mapPathMatchTypeToProto(value.PathMatchType),
		PathMatchValue: value.PathMatchValue,
		TimeoutMs:      value.TimeoutMS,
		Created:        timestamppb.New(value.Created),
		Updated:        timestamppb.New(value.Updated),
	}
}

func mapPathMatchType(
	value registryservicev1.RoutePathMatchType,
) (domain.RoutePathMatchType, error) {
	switch value {
	case registryservicev1.RoutePathMatchType_ROUTE_PATH_MATCH_TYPE_PREFIX:
		return domain.RoutePathMatchTypePrefix, nil
	case registryservicev1.RoutePathMatchType_ROUTE_PATH_MATCH_TYPE_PATH:
		return domain.RoutePathMatchTypePath, nil
	case registryservicev1.RoutePathMatchType_ROUTE_PATH_MATCH_TYPE_SAFE_REGEX:
		return domain.RoutePathMatchTypeSafeRegex, nil
	default:
		return "", ErrInvalidPathMatchType
	}
}

func mapPathMatchTypeToProto(
	value domain.RoutePathMatchType,
) registryservicev1.RoutePathMatchType {
	switch value {
	case domain.RoutePathMatchTypePrefix:
		return registryservicev1.RoutePathMatchType_ROUTE_PATH_MATCH_TYPE_PREFIX
	case domain.RoutePathMatchTypePath:
		return registryservicev1.RoutePathMatchType_ROUTE_PATH_MATCH_TYPE_PATH
	case domain.RoutePathMatchTypeSafeRegex:
		return registryservicev1.RoutePathMatchType_ROUTE_PATH_MATCH_TYPE_SAFE_REGEX
	default:
		return registryservicev1.RoutePathMatchType_ROUTE_PATH_MATCH_TYPE_UNSPECIFIED
	}
}

func mapVirtualHost(value *domain.VirtualHost) *registryservicev1.VirtualHost {
	if value == nil {
		return nil
	}

	return &registryservicev1.VirtualHost{
		Id:       value.ID.String(),
		Listener: mapListener(&value.Listener),
		Domains:  value.Domains,
		System:   value.System,
		Created:  timestamppb.New(value.Created),
		Updated:  timestamppb.New(value.Updated),
	}
}

func mapListener(value *domain.Listener) *registryservicev1.Listener {
	if value == nil {
		return nil
	}

	return &registryservicev1.Listener{
		Id:      value.ID.String(),
		Type:    mapListenerTypeToProto(value.Type),
		Address: value.Address,
		Port:    value.Port,
		System:  value.System,
		Created: timestamppb.New(value.Created),
		Updated: timestamppb.New(value.Updated),
	}
}

func mapListenerTypeToProto(
	value domain.ListenerType,
) registryservicev1.ListenerType {
	switch value {
	case domain.ListenerTypeHTTP:
		return registryservicev1.ListenerType_LISTENER_TYPE_HTTP
	case domain.ListenerTypeGRPC:
		return registryservicev1.ListenerType_LISTENER_TYPE_GRPC
	default:
		return registryservicev1.ListenerType_LISTENER_TYPE_UNSPECIFIED
	}
}

func mapCluster(value *domain.Cluster) *registryservicev1.Cluster {
	if value == nil {
		return nil
	}

	return &registryservicev1.Cluster{
		Id:               value.ID.String(),
		DiscoveryType:    mapClusterDiscoveryTypeToProto(value.DiscoveryType),
		Protocol:         mapClusterProtocolToProto(value.Protocol),
		LbPolicy:         mapClusterLBPolicyToProto(value.LBPolicy),
		ConnectTimeoutMs: value.ConnectTimeoutMS,
		Created:          timestamppb.New(value.Created),
		Updated:          timestamppb.New(value.Updated),
	}
}

func mapClusterDiscoveryTypeToProto(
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

func mapClusterProtocolToProto(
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

func mapClusterLBPolicyToProto(
	value domain.ClusterLBPolicy,
) registryservicev1.ClusterLBPolicy {
	switch value {
	case domain.ClusterLBPolicyRoundRobin:
		return registryservicev1.ClusterLBPolicy_CLUSTER_LB_POLICY_ROUND_ROBIN
	default:
		return registryservicev1.ClusterLBPolicy_CLUSTER_LB_POLICY_UNSPECIFIED
	}
}
