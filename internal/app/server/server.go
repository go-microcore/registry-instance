// Copyright (c) 2026 Microcore (https://microcore.dev)
// Licensed under the MIT License. See LICENSE file for details.

package server

import (
	"context"
	"log/slog"

	controllerclientworker "go.microcore.dev/controller-sdk/client/worker"
	registryservicev1 "go.microcore.dev/registry-contract/gen/microcore/registry/service/v1"
	"go.microcore.dev/runtime/shutdown"
	grpcserver "go.microcore.dev/runtime/transport/grpc/server"
	"google.golang.org/grpc/health"
	healthpb "google.golang.org/grpc/health/grpc_health_v1"
)

type (
	// Server represents a server application.
	Server struct {
		Config     *Config
		Options    *Options
		Logger     *slog.Logger
		Controller *Controller
		Transport  *Transport
	}

	// Controller wraps controller.
	Controller struct {
		Worker controllerclientworker.Worker
	}

	// Transport wraps transport.
	Transport struct {
		GRPC *GRPCTransport
	}

	// GRPCTransport wraps GRPC transport.
	GRPCTransport struct {
		ServerManager grpcserver.Manager
		HealthServer  *health.Server
		Handler       *GRPCTransportHandler
	}

	// GRPCTransportHandler wraps GRPC handlers.
	GRPCTransportHandler struct {
		Services  registryservicev1.ServicesServiceServer
		Actions   registryservicev1.ActionsServiceServer
		Instances registryservicev1.InstancesServiceServer
		Methods   registryservicev1.MethodsServiceServer

		ClusterEndpoints registryservicev1.ClusterEndpointsServiceServer
		Clusters         registryservicev1.ClustersServiceServer
		CORSPolicies     registryservicev1.CORSPoliciesServiceServer
		Listeners        registryservicev1.ListenersServiceServer
		Routes           registryservicev1.RoutesServiceServer
		TLSCertificates  registryservicev1.TLSCertificatesServiceServer
		TLSProfiles      registryservicev1.TLSProfilesServiceServer
		VirtualHosts     registryservicev1.VirtualHostsServiceServer
	}

	// Options defines server primary options.
	Options struct {
		Name    string
		Version string
	}
)

// Run executes the server application.
func (s *Server) Run(ctx context.Context) error {
	// Run the controller instance worker.
	// It registers the service instance with the Controller Service, maintains its heartbeat,
	// and automatically re-registers the instance if the Controller Service no longer has it.
	s.Controller.Worker.Run(ctx)

	// Setup grpc routing
	s.SetupGRPCRouting()

	// Up grpc server
	go s.Transport.GRPC.ServerManager.Up()

	// Set serving health status
	s.Transport.GRPC.HealthServer.SetServingStatus(
		"",
		healthpb.HealthCheckResponse_SERVING,
	)

	// Wait graceful shutdown
	code := shutdown.Wait()

	// Set not serving health status
	s.Transport.GRPC.HealthServer.SetServingStatus(
		"",
		healthpb.HealthCheckResponse_NOT_SERVING,
	)

	return shutdown.NewExitReason(code)
}

// SetupGRPCRouting registers all GRPC handlers for the server.
func (s *Server) SetupGRPCRouting() {
	// Services service
	registryservicev1.RegisterServicesServiceServer(
		s.Transport.GRPC.ServerManager.Core(),
		s.Transport.GRPC.Handler.Services,
	)

	// Actions service
	registryservicev1.RegisterActionsServiceServer(
		s.Transport.GRPC.ServerManager.Core(),
		s.Transport.GRPC.Handler.Actions,
	)

	// Instances service
	registryservicev1.RegisterInstancesServiceServer(
		s.Transport.GRPC.ServerManager.Core(),
		s.Transport.GRPC.Handler.Instances,
	)

	// Methods service
	registryservicev1.RegisterMethodsServiceServer(
		s.Transport.GRPC.ServerManager.Core(),
		s.Transport.GRPC.Handler.Methods,
	)

	// ClusterEndpoints service
	registryservicev1.RegisterClusterEndpointsServiceServer(
		s.Transport.GRPC.ServerManager.Core(),
		s.Transport.GRPC.Handler.ClusterEndpoints,
	)

	// Clusters service
	registryservicev1.RegisterClustersServiceServer(
		s.Transport.GRPC.ServerManager.Core(),
		s.Transport.GRPC.Handler.Clusters,
	)

	// CORSPolicies service
	registryservicev1.RegisterCORSPoliciesServiceServer(
		s.Transport.GRPC.ServerManager.Core(),
		s.Transport.GRPC.Handler.CORSPolicies,
	)

	// Listeners service
	registryservicev1.RegisterListenersServiceServer(
		s.Transport.GRPC.ServerManager.Core(),
		s.Transport.GRPC.Handler.Listeners,
	)

	// Routes service
	registryservicev1.RegisterRoutesServiceServer(
		s.Transport.GRPC.ServerManager.Core(),
		s.Transport.GRPC.Handler.Routes,
	)

	// TLSCertificates service
	registryservicev1.RegisterTLSCertificatesServiceServer(
		s.Transport.GRPC.ServerManager.Core(),
		s.Transport.GRPC.Handler.TLSCertificates,
	)

	// TLSProfiles service
	registryservicev1.RegisterTLSProfilesServiceServer(
		s.Transport.GRPC.ServerManager.Core(),
		s.Transport.GRPC.Handler.TLSProfiles,
	)

	// VirtualHosts service
	registryservicev1.RegisterVirtualHostsServiceServer(
		s.Transport.GRPC.ServerManager.Core(),
		s.Transport.GRPC.Handler.VirtualHosts,
	)
}
