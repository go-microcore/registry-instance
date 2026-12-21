//go:build wireinject

// Copyright (c) 2026 Microcore (https://microcore.dev)
// Licensed under the MIT License. See LICENSE file for details.

package seed

import (
	"context"
	"fmt"
	"log/slog"

	"github.com/google/wire"
	authservicev1 "go.microcore.dev/auth-contract/gen/microcore/auth/service/v1"
	authsdkpoliciesp "go.microcore.dev/auth-sdk/policies"
	authservicepoliciesp "go.microcore.dev/auth-service/pkg/port/inbound/policies"
	authservicepoliciess "go.microcore.dev/auth-service/pkg/services/policies"
	corspoliciesrepopostgresoa "go.microcore.dev/controller-service/pkg/adapter/outbound/cors_policies/repository/postgres"
	listenersrepopostgresoa "go.microcore.dev/controller-service/pkg/adapter/outbound/listeners/repository/postgres"
	virtualhostsrepopostgresoa "go.microcore.dev/controller-service/pkg/adapter/outbound/virtual_hosts/repository/postgres"
	xdssyncoa "go.microcore.dev/controller-service/pkg/adapter/outbound/xds/sync/redis"
	corspoliciesip "go.microcore.dev/controller-service/pkg/port/inbound/cors_policies"
	listenersip "go.microcore.dev/controller-service/pkg/port/inbound/listeners"
	virtualhostsip "go.microcore.dev/controller-service/pkg/port/inbound/virtual_hosts"
	corspoliciesrepoop "go.microcore.dev/controller-service/pkg/port/outbound/cors_policies/repository"
	listenersrepoop "go.microcore.dev/controller-service/pkg/port/outbound/listeners/repository"
	virtualhostsrepoop "go.microcore.dev/controller-service/pkg/port/outbound/virtual_hosts/repository"
	xdssyncop "go.microcore.dev/controller-service/pkg/port/outbound/xds/sync"
	corspoliciess "go.microcore.dev/controller-service/pkg/services/cors_policies"
	listenerss "go.microcore.dev/controller-service/pkg/services/listeners"
	virtualhostss "go.microcore.dev/controller-service/pkg/services/virtual_hosts"
	"go.microcore.dev/runtime/db/postgres"
	postgresclient "go.microcore.dev/runtime/db/postgres/client"
	"go.microcore.dev/runtime/db/redis"
	redisclient "go.microcore.dev/runtime/db/redis/client"
	"go.microcore.dev/runtime/log"
	"go.microcore.dev/runtime/telemetry"
	grpcclient "go.microcore.dev/runtime/transport/grpc/client"
	grpcclientcore "go.microcore.dev/runtime/transport/grpc/client/core"
	"google.golang.org/grpc/credentials/insecure"
)

type authServiceGRPCClientManager struct {
	grpcclient.Manager
}

func Init(ctx context.Context, opts *Options) (*Seed, error) {
	wire.Build(
		NewConfig,
		newLogger,
		newTelemetryManager,
		newRedisManager,
		newPostgresManager,
		// Auth
		newAuthServicePolicies,
		newAuthSDKPolicies,
		// GRPC clients
		newAuthServiceGRPCClientManager,
		// Outbound adapter
		newListenersRepositoryOutboundAdapter,
		newVirtualHostsRepositoryOutboundAdapter,
		newCORSPoliciesRepositoryOutboundAdapter,
		newXDSSyncOutboundAdapter,
		// Service
		newCORSPoliciesService,
		newListenersService,
		newVirtualHostsService,

		newSeed,
	)
	return nil, nil
}

func newLogger(
	cfg *Config,
) *slog.Logger {
	return log.New(cfg.Service.Name)
}

func newTelemetryManager(
	ctx context.Context,
	cfg *Config,
) (telemetry.Manager, error) {
	if cfg.Telemetry.Enabled {
		manager, err := telemetry.NewDefaultInsecureOtlpGrpc(
			ctx,
			cfg.Telemetry.Server,
			cfg.Service.Name,
		)
		if err != nil {
			return nil, fmt.Errorf("init telemetry manager: %w", err)
		}
		return manager, nil
	}
	return nil, nil
}

func newRedisManager(
	cfg *Config,
	telemetryManager telemetry.Manager,
) (redis.Manager, error) {
	manager := redis.New(
		redis.WithClientOptions(
			redisclient.WithAddr(cfg.Redis.Addr),
			redisclient.WithPassword(cfg.Redis.Password),
			redisclient.WithDB(cfg.Redis.DB),
		),
	)
	if cfg.Telemetry.Enabled {
		if err := manager.SetTelemetryManager(telemetryManager); err != nil {
			return nil, fmt.Errorf("init redis manager: set telemetry manager: %w", err)
		}
	}
	return manager, nil
}

func newPostgresManager(
	cfg *Config,
	telemetryManager telemetry.Manager,
) (postgres.Manager, error) {
	manager, err := postgres.New(
		postgres.WithClientOptions(
			postgresclient.WithPostgresDSN(
				fmt.Sprintf("host=%s port=%s user=%s password=%s dbname=%s sslmode=%s",
					cfg.Postgres.Host,
					cfg.Postgres.Port,
					cfg.Postgres.User,
					cfg.Postgres.Password,
					cfg.Postgres.DB,
					cfg.Postgres.SSL,
				),
			),
		),
	)
	if err != nil {
		return nil, fmt.Errorf("init postgres manager: %w", err)
	}
	if cfg.Telemetry.Enabled {
		if err := manager.SetTelemetryManager(telemetryManager); err != nil {
			return nil, fmt.Errorf("init postgres manager: set telemetry manager: %w", err)
		}
	}
	return manager, nil
}

// Auth

func newAuthServicePolicies() (authservicepoliciesp.Policies, error) {
	adapter, err := authservicepoliciess.Init(
		&authservicepoliciess.Options{
			Repository:       nil,
			Projection:       nil,
			Sync:             nil,
			MessagingManager: nil,
		},
	)
	if err != nil {
		return nil, fmt.Errorf("init auth service policies service: %w", err)
	}
	return adapter, nil
}

func newAuthSDKPolicies(
	service authservicepoliciesp.Policies,
) (authsdkpoliciesp.Policies, error) {
	policies, err := authsdkpoliciesp.Init(
		&authsdkpoliciesp.Options{
			Service: service,
		},
	)
	if err != nil {
		return nil, fmt.Errorf("init auth sdk policies: %w", err)
	}
	return policies, nil
}

func newAuthServiceGRPCClientManager(
	cfg *Config,
	telemetryManager telemetry.Manager,
) (*authServiceGRPCClientManager, error) {
	manager, err := grpcclient.New(
		cfg.Auth.ServiceServer,
		grpcclient.WithCoreOptions(
			grpcclientcore.WithTransportCredentials(insecure.NewCredentials()),
			grpcclientcore.WithChainUnaryInterceptor(
				grpcclient.UnaryTelemetryInterceptor(telemetryManager),
			),
			grpcclientcore.WithChainStreamInterceptor(
				grpcclient.StreamTelemetryInterceptor(telemetryManager),
			),
		),
	)
	if err != nil {
		return nil, fmt.Errorf("new auth service grpc client manager: %w", err)
	}

	return &authServiceGRPCClientManager{manager}, nil
}

// Outbound adapter

func newListenersRepositoryOutboundAdapter(
	postgresManager postgres.Manager,
) (listenersrepoop.Repository, error) {
	adapter, err := listenersrepopostgresoa.Init(
		&listenersrepopostgresoa.Options{
			PostgresManager: postgresManager,
		},
	)
	if err != nil {
		return nil, fmt.Errorf("init listeners repository outbound adapter: %w", err)
	}
	return adapter, nil
}

func newVirtualHostsRepositoryOutboundAdapter(
	postgresManager postgres.Manager,
) (virtualhostsrepoop.Repository, error) {
	adapter, err := virtualhostsrepopostgresoa.Init(
		&virtualhostsrepopostgresoa.Options{
			PostgresManager: postgresManager,
		},
	)
	if err != nil {
		return nil, fmt.Errorf("init virtual hosts repository outbound adapter: %w", err)
	}
	return adapter, nil
}

func newCORSPoliciesRepositoryOutboundAdapter(
	postgresManager postgres.Manager,
) (corspoliciesrepoop.Repository, error) {
	adapter, err := corspoliciesrepopostgresoa.Init(
		&corspoliciesrepopostgresoa.Options{
			PostgresManager: postgresManager,
		},
	)
	if err != nil {
		return nil, fmt.Errorf("init cors policies repository outbound adapter: %w", err)
	}
	return adapter, nil
}

func newXDSSyncOutboundAdapter(
	redisManager redis.Manager,
) (xdssyncop.Sync, error) {
	adapter, err := xdssyncoa.Init(
		&xdssyncoa.Options{
			RedisManager: redisManager,
		},
	)
	if err != nil {
		return nil, fmt.Errorf("init xds sync outbound adapter: %w", err)
	}
	return adapter, nil
}

// Service

func newCORSPoliciesService(
	repository corspoliciesrepoop.Repository,
	xdsSync xdssyncop.Sync,
) (corspoliciesip.CORSPolicies, error) {
	service, err := corspoliciess.Init(
		&corspoliciess.Options{
			Repository: repository,
			XDSSync:    xdsSync,
		},
	)
	if err != nil {
		return nil, fmt.Errorf("init cors policies service: %w", err)
	}
	return service, nil
}

func newListenersService(
	repository listenersrepoop.Repository,
	xdsSync xdssyncop.Sync,
) (listenersip.Listeners, error) {
	service, err := listenerss.Init(
		&listenerss.Options{
			Repository: repository,
			XDSSync:    xdsSync,
		},
	)
	if err != nil {
		return nil, fmt.Errorf("init listeners service: %w", err)
	}
	return service, nil
}

func newVirtualHostsService(
	repository virtualhostsrepoop.Repository,
	xdsSync xdssyncop.Sync,
) (virtualhostsip.VirtualHosts, error) {
	service, err := virtualhostss.Init(
		&virtualhostss.Options{
			Repository: repository,
			XDSSync:    xdsSync,
		},
	)
	if err != nil {
		return nil, fmt.Errorf("init virtual hosts service: %w", err)
	}
	return service, nil
}

func newSeed(
	options *Options,
	config *Config,
	logger *slog.Logger,
	authServiceGRPCClientManager *authServiceGRPCClientManager,
	authsdkpolicies authsdkpoliciesp.Policies,
	// Services
	virtualHostsService virtualhostsip.VirtualHosts,
	listenersService listenersip.Listeners,
	corsPoliciesService corspoliciesip.CORSPolicies,
) *Seed {
	return &Seed{
		Options:             options,
		Config:              config,
		Logger:              logger,
		VirtualHostsService: virtualHostsService,
		ListenersService:    listenersService,
		CORSPoliciesService: corsPoliciesService,
		AuthService: &AuthService{
			Roles:    authservicev1.NewRolesServiceClient(authServiceGRPCClientManager.Core()),
			Tokens:   authservicev1.NewTokensServiceClient(authServiceGRPCClientManager.Core()),
			Policies: authservicev1.NewPoliciesServiceClient(authServiceGRPCClientManager.Core()),
		},
		AuthSDKPolicies: authsdkpolicies,
	}
}
