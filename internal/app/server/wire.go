//go:build wireinject

// Copyright (c) 2026 Microcore (https://microcore.dev)
// Licensed under the MIT License. See LICENSE file for details.

package server

import (
	"context"
	"fmt"
	"log/slog"
	"time"

	"github.com/IBM/sarama"
	"github.com/ThreeDotsLabs/watermill-kafka/v3/pkg/kafka"
	"github.com/ThreeDotsLabs/watermill-nats/v2/pkg/nats"
	"github.com/ThreeDotsLabs/watermill/message"
	"github.com/google/uuid"
	"github.com/google/wire"
	natsgo "github.com/nats-io/nats.go"
	auditclient "go.microcore.dev/audit-sdk/client"
	authauthorizer "go.microcore.dev/auth-sdk/authorizer"
	authpolicies "go.microcore.dev/auth-sdk/authorizer/policies"
	authroles "go.microcore.dev/auth-sdk/authorizer/roles"
	authgrpcinterceptor "go.microcore.dev/auth-sdk/grpc/interceptor"
	tokensprojectionoa "go.microcore.dev/auth-sdk/tokens/projection"
	tokenscachedistributedoa "go.microcore.dev/auth-service/pkg/adapter/outbound/tokens/cache/distributed/redis"
	tokenscachelocaloa "go.microcore.dev/auth-service/pkg/adapter/outbound/tokens/cache/local/lru"
	tokensvalidatorjwtoa "go.microcore.dev/auth-service/pkg/adapter/outbound/tokens/validator/jwt"
	tokenscachedistributedop "go.microcore.dev/auth-service/pkg/port/outbound/tokens/cache/distributed"
	tokenscachelocalop "go.microcore.dev/auth-service/pkg/port/outbound/tokens/cache/local"
	tokensprojectionop "go.microcore.dev/auth-service/pkg/port/outbound/tokens/projection"
	tokensvalidatorop "go.microcore.dev/auth-service/pkg/port/outbound/tokens/validator"
	controllerclientworker "go.microcore.dev/controller-sdk/client/worker"
	controllergrpcinterceptor "go.microcore.dev/controller-sdk/grpc/interceptor"
	controllergrpcinterceptormethods "go.microcore.dev/controller-sdk/grpc/interceptor/methods"
	actionsrepopostgresoa "go.microcore.dev/controller-service/pkg/adapter/outbound/actions/repository/postgres"
	clusterendpointsrepopostgresoa "go.microcore.dev/controller-service/pkg/adapter/outbound/cluster_endpoints/repository/postgres"
	clustersrepopostgresoa "go.microcore.dev/controller-service/pkg/adapter/outbound/clusters/repository/postgres"
	corspoliciesrepopostgresoa "go.microcore.dev/controller-service/pkg/adapter/outbound/cors_policies/repository/postgres"
	instancesrepopostgresoa "go.microcore.dev/controller-service/pkg/adapter/outbound/instances/repository/postgres"
	listenersrepopostgresoa "go.microcore.dev/controller-service/pkg/adapter/outbound/listeners/repository/postgres"
	methodsrepopostgresoa "go.microcore.dev/controller-service/pkg/adapter/outbound/methods/repository/postgres"
	routesrepopostgresoa "go.microcore.dev/controller-service/pkg/adapter/outbound/routes/repository/postgres"
	servicesrepopostgresoa "go.microcore.dev/controller-service/pkg/adapter/outbound/services/repository/postgres"
	tlscertificatesrepopostgresoa "go.microcore.dev/controller-service/pkg/adapter/outbound/tls_certificates/repository/postgres"
	tlsprofilesrepopostgresoa "go.microcore.dev/controller-service/pkg/adapter/outbound/tls_profiles/repository/postgres"
	virtualhostsrepopostgresoa "go.microcore.dev/controller-service/pkg/adapter/outbound/virtual_hosts/repository/postgres"
	xdssyncoa "go.microcore.dev/controller-service/pkg/adapter/outbound/xds/sync/redis"
	actionsip "go.microcore.dev/controller-service/pkg/port/inbound/actions"
	clusterendpointsip "go.microcore.dev/controller-service/pkg/port/inbound/cluster_endpoints"
	clustersip "go.microcore.dev/controller-service/pkg/port/inbound/clusters"
	corspoliciesip "go.microcore.dev/controller-service/pkg/port/inbound/cors_policies"
	instancesip "go.microcore.dev/controller-service/pkg/port/inbound/instances"
	listenersip "go.microcore.dev/controller-service/pkg/port/inbound/listeners"
	methodsip "go.microcore.dev/controller-service/pkg/port/inbound/methods"
	routesip "go.microcore.dev/controller-service/pkg/port/inbound/routes"
	servicesip "go.microcore.dev/controller-service/pkg/port/inbound/services"
	tlscertificatesip "go.microcore.dev/controller-service/pkg/port/inbound/tls_certificates"
	tlsprofilesip "go.microcore.dev/controller-service/pkg/port/inbound/tls_profiles"
	virtualhostsip "go.microcore.dev/controller-service/pkg/port/inbound/virtual_hosts"
	actionsrepoop "go.microcore.dev/controller-service/pkg/port/outbound/actions/repository"
	clusterendpointsrepoop "go.microcore.dev/controller-service/pkg/port/outbound/cluster_endpoints/repository"
	clustersrepoop "go.microcore.dev/controller-service/pkg/port/outbound/clusters/repository"
	corspoliciesrepoop "go.microcore.dev/controller-service/pkg/port/outbound/cors_policies/repository"
	instancesrepoop "go.microcore.dev/controller-service/pkg/port/outbound/instances/repository"
	listenersrepoop "go.microcore.dev/controller-service/pkg/port/outbound/listeners/repository"
	methodsrepoop "go.microcore.dev/controller-service/pkg/port/outbound/methods/repository"
	routesrepoop "go.microcore.dev/controller-service/pkg/port/outbound/routes/repository"
	servicesrepoop "go.microcore.dev/controller-service/pkg/port/outbound/services/repository"
	tlscertificatesrepoop "go.microcore.dev/controller-service/pkg/port/outbound/tls_certificates/repository"
	tlsprofilesrepoop "go.microcore.dev/controller-service/pkg/port/outbound/tls_profiles/repository"
	virtualhostsrepoop "go.microcore.dev/controller-service/pkg/port/outbound/virtual_hosts/repository"
	xdssyncop "go.microcore.dev/controller-service/pkg/port/outbound/xds/sync"
	actionss "go.microcore.dev/controller-service/pkg/services/actions"
	clusterendpointss "go.microcore.dev/controller-service/pkg/services/cluster_endpoints"
	clusterss "go.microcore.dev/controller-service/pkg/services/clusters"
	corspoliciess "go.microcore.dev/controller-service/pkg/services/cors_policies"
	instancess "go.microcore.dev/controller-service/pkg/services/instances"
	listenerss "go.microcore.dev/controller-service/pkg/services/listeners"
	methodss "go.microcore.dev/controller-service/pkg/services/methods"
	routess "go.microcore.dev/controller-service/pkg/services/routes"
	servicess "go.microcore.dev/controller-service/pkg/services/services"
	tlscertificatess "go.microcore.dev/controller-service/pkg/services/tls_certificates"
	tlsprofiless "go.microcore.dev/controller-service/pkg/services/tls_profiles"
	virtualhostss "go.microcore.dev/controller-service/pkg/services/virtual_hosts"
	registryservicev1 "go.microcore.dev/registry-contract/gen/microcore/registry/service/v1"
	actionsgrpcv1a "go.microcore.dev/registry-instance/internal/adapter/inbound/grpc/handler/v1/actions"
	clusterendpointsgrpcv1a "go.microcore.dev/registry-instance/internal/adapter/inbound/grpc/handler/v1/cluster_endpoints"
	clustersgrpcv1a "go.microcore.dev/registry-instance/internal/adapter/inbound/grpc/handler/v1/clusters"
	corspoliciesgrpcv1a "go.microcore.dev/registry-instance/internal/adapter/inbound/grpc/handler/v1/cors_policies"
	instancesgrpcv1a "go.microcore.dev/registry-instance/internal/adapter/inbound/grpc/handler/v1/instances"
	listenersgrpcv1a "go.microcore.dev/registry-instance/internal/adapter/inbound/grpc/handler/v1/listeners"
	methodsgrpcv1a "go.microcore.dev/registry-instance/internal/adapter/inbound/grpc/handler/v1/methods"
	routesgrpcv1a "go.microcore.dev/registry-instance/internal/adapter/inbound/grpc/handler/v1/routes"
	servicesgrpcv1a "go.microcore.dev/registry-instance/internal/adapter/inbound/grpc/handler/v1/services"
	tlscertificatesgrpcv1a "go.microcore.dev/registry-instance/internal/adapter/inbound/grpc/handler/v1/tls_certificates"
	tlsprofilesgrpcv1a "go.microcore.dev/registry-instance/internal/adapter/inbound/grpc/handler/v1/tls_profiles"
	virtualhostsgrpcv1a "go.microcore.dev/registry-instance/internal/adapter/inbound/grpc/handler/v1/virtual_hosts"
	"go.microcore.dev/runtime/db/postgres"
	postgresclient "go.microcore.dev/runtime/db/postgres/client"
	"go.microcore.dev/runtime/db/redis"
	redisclient "go.microcore.dev/runtime/db/redis/client"
	"go.microcore.dev/runtime/log"
	"go.microcore.dev/runtime/messaging"
	kafkapub "go.microcore.dev/runtime/messaging/publisher/kafka"
	natspub "go.microcore.dev/runtime/messaging/publisher/nats"
	redispub "go.microcore.dev/runtime/messaging/publisher/redis"
	kafkasub "go.microcore.dev/runtime/messaging/subscriber/kafka"
	natssub "go.microcore.dev/runtime/messaging/subscriber/nats"
	redissub "go.microcore.dev/runtime/messaging/subscriber/redis"
	"go.microcore.dev/runtime/telemetry"
	grpcclient "go.microcore.dev/runtime/transport/grpc/client"
	grpcclientcore "go.microcore.dev/runtime/transport/grpc/client/core"
	grpcserver "go.microcore.dev/runtime/transport/grpc/server"
	grpcservercore "go.microcore.dev/runtime/transport/grpc/server/core"
	grpcserverlistener "go.microcore.dev/runtime/transport/grpc/server/listener"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/health"
	healthpb "google.golang.org/grpc/health/grpc_health_v1"
	"google.golang.org/grpc/keepalive"
	"google.golang.org/protobuf/reflect/protoreflect"
)

type (
	messmanager struct {
		service    messaging.Manager
		auth       messaging.Manager
		controller messaging.Manager
	}
)

func Init(ctx context.Context, opts *Options) (*Server, error) {
	wire.Build(
		NewConfig,
		newLogger,
		newTelemetryManager,
		newRedisManager,
		newPostgresManager,
		newMessagingManager,
		newGRPCServerManager,
		newGRPCHealthServer,
		// Audit
		newAuditClient,
		// Controller
		newControllerClientWorker,
		newControllerInterceptorMethods,
		// Auth
		newAuthTokensLocalCache,
		newAuthTokensDistributedCache,
		newAuthTokensProjection,
		newAuthTokensValidator,
		newAuthAuthorizerRoles,
		newAuthAuthorizerPolicies,
		newAuthAuthorizer,
		// Outbound adapter
		newServicesRepositoryOutboundAdapter,
		newActionsRepositoryOutboundAdapter,
		newInstancesRepositoryOutboundAdapter,
		newMethodsRepositoryOutboundAdapter,
		newClusterEndpointsRepositoryOutboundAdapter,
		newClustersRepositoryOutboundAdapter,
		newCORSPoliciesRepositoryOutboundAdapter,
		newListenersRepositoryOutboundAdapter,
		newRoutesRepositoryOutboundAdapter,
		newTLSCertificatesRepositoryOutboundAdapter,
		newTLSProfilesRepositoryOutboundAdapter,
		newVirtualHostsRepositoryOutboundAdapter,
		newXDSSyncOutboundAdapter,
		// Service
		newServicesService,
		newActionsService,
		newInstancesService,
		newMethodsService,
		newClusterEndpointsService,
		newClustersService,
		newCORSPoliciesService,
		newListenersService,
		newRoutesService,
		newTLSCertificatesService,
		newTLSProfilesService,
		newVirtualHostsService,
		// GRPC handler
		newServicesGRPCHandler,
		newActionsGRPCHandler,
		newInstancesGRPCHandler,
		newMethodsGRPCHandler,
		newClusterEndpointsGRPCHandler,
		newClustersGRPCHandler,
		newCORSPoliciesGRPCHandler,
		newListenersGRPCHandler,
		newRoutesGRPCHandler,
		newTLSCertificatesGRPCHandler,
		newTLSProfilesGRPCHandler,
		newVirtualHostsGRPCHandler,
		// GRPC interceptor
		newAuthGRPCInterceptor,
		newControllerGRPCInterceptor,

		newServer,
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

func newMessagingManager(
	ctx context.Context,
	opts *Options,
	cfg *Config,
	telemetryManager telemetry.Manager,
) (*messmanager, error) {
	var (
		servicesubscriber    message.Subscriber
		authsubscriber       message.Subscriber
		controllersubscriber message.Subscriber
		servicepublisher     message.Publisher
		authpublisher        message.Publisher
		controllerpublisher  message.Publisher
		err                  error
	)

	switch cfg.Messaging.Transport {
	case "_kafka":
		servicesubscriber, err = kafkasub.New(
			opts.Name,
			kafkasub.WithBrokers(cfg.Kafka.Brokers),
		)
		if err != nil {
			return nil, fmt.Errorf("init messaging kafka service subscriber: %w", err)
		}

		saramaSubscriberConfig := kafka.DefaultSaramaSubscriberConfig()
		saramaSubscriberConfig.Consumer.Offsets.Initial = sarama.OffsetNewest
		saramaSubscriberConfig.Consumer.Offsets.AutoCommit.Enable = false

		authsubscriber, err = kafkasub.New(
			uuid.NewString(),
			kafkasub.WithBrokers(cfg.Kafka.Brokers),
			kafkasub.WithSaramaConfig(saramaSubscriberConfig),
		)
		if err != nil {
			return nil, fmt.Errorf("init messaging kafka auth subscriber: %w", err)
		}

		controllersubscriber, err = kafkasub.New(
			uuid.NewString(),
			kafkasub.WithBrokers(cfg.Kafka.Brokers),
			kafkasub.WithSaramaConfig(saramaSubscriberConfig),
		)
		if err != nil {
			return nil, fmt.Errorf("init messaging kafka controller subscriber: %w", err)
		}

		servicepublisher, err = kafkapub.New(
			kafkapub.WithBrokers(cfg.Kafka.Brokers),
		)
		if err != nil {
			return nil, fmt.Errorf("init messaging kafka service publisher: %w", err)
		}

		authpublisher, err = kafkapub.New(
			kafkapub.WithBrokers(cfg.Kafka.Brokers),
		)
		if err != nil {
			return nil, fmt.Errorf("init messaging kafka auth publisher: %w", err)
		}

		controllerpublisher, err = kafkapub.New(
			kafkapub.WithBrokers(cfg.Kafka.Brokers),
		)
		if err != nil {
			return nil, fmt.Errorf("init messaging kafka controller publisher: %w", err)
		}
	case "_nats":
		servicesubscriber, err = natssub.New(
			opts.Name,
			natssub.WithURL(cfg.Nats.URL),
		)
		if err != nil {
			return nil, fmt.Errorf("init messaging nats service subscriber: %w", err)
		}

		authgroup := uuid.NewString()
		authsubscriber, err = natssub.New(
			authgroup,
			natssub.WithURL(cfg.Nats.URL),
			natssub.WithJetStream(
				nats.JetStreamConfig{
					Disabled:      false,
					AutoProvision: true,
					SubscribeOptions: []natsgo.SubOpt{
						natsgo.AckExplicit(),
						natsgo.DeliverNew(),
						natsgo.InactiveThreshold(1 * time.Minute),
					},
					AckAsync:      false,
					DurablePrefix: authgroup,
				},
			),
		)
		if err != nil {
			return nil, fmt.Errorf("init messaging nats auth subscriber: %w", err)
		}

		controllergroup := uuid.NewString()
		controllersubscriber, err = natssub.New(
			controllergroup,
			natssub.WithURL(cfg.Nats.URL),
			natssub.WithJetStream(
				nats.JetStreamConfig{
					Disabled:      false,
					AutoProvision: true,
					SubscribeOptions: []natsgo.SubOpt{
						natsgo.AckExplicit(),
						natsgo.DeliverNew(),
						natsgo.InactiveThreshold(1 * time.Minute),
					},
					AckAsync:      false,
					DurablePrefix: controllergroup,
				},
			),
		)
		if err != nil {
			return nil, fmt.Errorf("init messaging nats controller subscriber: %w", err)
		}

		servicepublisher, err = natspub.New(
			natspub.WithURL(cfg.Nats.URL),
		)
		if err != nil {
			return nil, fmt.Errorf("init messaging nats service publisher: %w", err)
		}

		authpublisher, err = natspub.New(
			natspub.WithURL(cfg.Nats.URL),
		)
		if err != nil {
			return nil, fmt.Errorf("init messaging nats auth publisher: %w", err)
		}

		controllerpublisher, err = natspub.New(
			natspub.WithURL(cfg.Nats.URL),
		)
		if err != nil {
			return nil, fmt.Errorf("init messaging nats controller publisher: %w", err)
		}
	case "redis":
		serviceSubscriberManager := redis.New(
			redis.WithClientOptions(
				redisclient.WithAddr(cfg.Redis.Addr),
				redisclient.WithPassword(cfg.Redis.Password),
				redisclient.WithDB(cfg.Redis.DB),
			),
			redis.WithoutShutdownHandler(),
		)

		authSubscriberManager := redis.New(
			redis.WithClientOptions(
				redisclient.WithAddr(cfg.Redis.Addr),
				redisclient.WithPassword(cfg.Redis.Password),
				redisclient.WithDB(cfg.Redis.DB),
			),
			redis.WithoutShutdownHandler(),
		)

		controllerSubscriberManager := redis.New(
			redis.WithClientOptions(
				redisclient.WithAddr(cfg.Redis.Addr),
				redisclient.WithPassword(cfg.Redis.Password),
				redisclient.WithDB(cfg.Redis.DB),
			),
			redis.WithoutShutdownHandler(),
		)

		servicePublisherManager := redis.New(
			redis.WithClientOptions(
				redisclient.WithAddr(cfg.Redis.Addr),
				redisclient.WithPassword(cfg.Redis.Password),
				redisclient.WithDB(cfg.Redis.DB),
			),
			redis.WithoutShutdownHandler(),
		)

		authPublisherManager := redis.New(
			redis.WithClientOptions(
				redisclient.WithAddr(cfg.Redis.Addr),
				redisclient.WithPassword(cfg.Redis.Password),
				redisclient.WithDB(cfg.Redis.DB),
			),
			redis.WithoutShutdownHandler(),
		)

		controllerPublisherManager := redis.New(
			redis.WithClientOptions(
				redisclient.WithAddr(cfg.Redis.Addr),
				redisclient.WithPassword(cfg.Redis.Password),
				redisclient.WithDB(cfg.Redis.DB),
			),
			redis.WithoutShutdownHandler(),
		)

		if cfg.Telemetry.Enabled {
			if err := serviceSubscriberManager.SetTelemetryManager(telemetryManager); err != nil {
				return nil, fmt.Errorf("init messaging service subscriber redis manager: set telemetry manager: %w", err)
			}
			if err := authSubscriberManager.SetTelemetryManager(telemetryManager); err != nil {
				return nil, fmt.Errorf("init messaging auth subscriber redis manager: set telemetry manager: %w", err)
			}
			if err := controllerSubscriberManager.SetTelemetryManager(telemetryManager); err != nil {
				return nil, fmt.Errorf("init messaging controller subscriber redis manager: set telemetry manager: %w", err)
			}
			if err := servicePublisherManager.SetTelemetryManager(telemetryManager); err != nil {
				return nil, fmt.Errorf("init messaging service publisher redis manager: set telemetry manager: %w", err)
			}
			if err := authPublisherManager.SetTelemetryManager(telemetryManager); err != nil {
				return nil, fmt.Errorf("init messaging auth publisher redis manager: set telemetry manager: %w", err)
			}
			if err := controllerPublisherManager.SetTelemetryManager(telemetryManager); err != nil {
				return nil, fmt.Errorf("init messaging controller publisher redis manager: set telemetry manager: %w", err)
			}
		}

		servicesubscriber, err = redissub.New(
			opts.Name,
			redissub.WithClient(
				serviceSubscriberManager.Client(),
			),
		)
		if err != nil {
			return nil, fmt.Errorf("init messaging redis service subscriber: %w", err)
		}

		authsubscriber, err = redissub.New(
			uuid.NewString(),
			redissub.WithClient(
				authSubscriberManager.Client(),
			),
			redissub.WithOldestId("$"),
		)
		if err != nil {
			return nil, fmt.Errorf("init messaging redis auth subscriber: %w", err)
		}

		controllersubscriber, err = redissub.New(
			uuid.NewString(),
			redissub.WithClient(
				controllerSubscriberManager.Client(),
			),
			redissub.WithOldestId("$"),
		)
		if err != nil {
			return nil, fmt.Errorf("init messaging redis controller subscriber: %w", err)
		}

		servicepublisher, err = redispub.New(
			redispub.WithClient(
				servicePublisherManager.Client(),
			),
		)
		if err != nil {
			return nil, fmt.Errorf("init messaging redis service publisher: %w", err)
		}

		authpublisher, err = redispub.New(
			redispub.WithClient(
				authPublisherManager.Client(),
			),
		)
		if err != nil {
			return nil, fmt.Errorf("init messaging redis auth publisher: %w", err)
		}

		controllerpublisher, err = redispub.New(
			redispub.WithClient(
				controllerPublisherManager.Client(),
			),
		)
		if err != nil {
			return nil, fmt.Errorf("init messaging redis controller publisher: %w", err)
		}
	default:
		return nil, fmt.Errorf("messaging transport not implemented: %s", cfg.Messaging.Transport)
	}

	service, err := messaging.New(
		messaging.WithSubscriber(servicesubscriber),
		messaging.WithPublisher(servicepublisher),
	)
	if err != nil {
		return nil, fmt.Errorf("init messaging service manager: %w", err)
	}

	auth, err := messaging.New(
		messaging.WithSubscriber(authsubscriber),
		messaging.WithPublisher(authpublisher),
	)
	if err != nil {
		return nil, fmt.Errorf("init messaging auth manager: %w", err)
	}

	controller, err := messaging.New(
		messaging.WithSubscriber(controllersubscriber),
		messaging.WithPublisher(controllerpublisher),
	)
	if err != nil {
		return nil, fmt.Errorf("init messaging controller manager: %w", err)
	}

	if cfg.Telemetry.Enabled {
		service.SetTelemetryManager(telemetryManager)
		auth.SetTelemetryManager(telemetryManager)
		controller.SetTelemetryManager(telemetryManager)
	}

	return &messmanager{
		service:    service,
		auth:       auth,
		controller: controller,
	}, nil
}

func newGRPCServerManager(
	cfg *Config,
	telemetryManager telemetry.Manager,
	authInterceptor authgrpcinterceptor.Interceptor,
	controllerInterceptor controllergrpcinterceptor.Interceptor,
) (grpcserver.Manager, error) {
	manager, err := grpcserver.New(
		grpcserver.WithListenerOptions(
			grpcserverlistener.WithHostname(cfg.GRPCServer.Host),
			grpcserverlistener.WithPort(cfg.GRPCServer.Port),
		),
		grpcserver.WithCoreOptions(
			grpcservercore.WithSharedWriteBuffer(cfg.GRPCServer.SharedWriteBuffer),
			grpcservercore.WithWriteBufferSize(cfg.GRPCServer.WriteBufferSize),
			grpcservercore.WithReadBufferSize(cfg.GRPCServer.ReadBufferSize),
			grpcservercore.WithInitialWindowSize(cfg.GRPCServer.InitialWindowSize),
			grpcservercore.WithInitialConnWindowSize(cfg.GRPCServer.InitialConnWindowSize),
			grpcservercore.WithKeepaliveParams(
				keepalive.ServerParameters{
					MaxConnectionIdle:     cfg.GRPCServer.KeepaliveMaxConnectionIdle,
					MaxConnectionAge:      cfg.GRPCServer.KeepaliveMaxConnectionAge,
					MaxConnectionAgeGrace: cfg.GRPCServer.KeepaliveMaxConnectionAgeGrace,
					Time:                  cfg.GRPCServer.KeepaliveTime,
					Timeout:               cfg.GRPCServer.KeepaliveTimeout,
				},
			),
			grpcservercore.WithKeepaliveEnforcementPolicy(
				keepalive.EnforcementPolicy{
					MinTime:             cfg.GRPCServer.KeepaliveEnforcementPolicyMinTime,
					PermitWithoutStream: cfg.GRPCServer.KeepaliveEnforcementPolicyPermitWithoutStream,
				},
			),
			grpcservercore.WithMaxRecvMsgSize(cfg.GRPCServer.MaxRecvMsgSize),
			grpcservercore.WithMaxSendMsgSize(cfg.GRPCServer.MaxSendMsgSize),
			grpcservercore.WithMaxConcurrentStreams(cfg.GRPCServer.MaxConcurrentStreams),
			grpcservercore.WithChainUnaryInterceptor(
				grpcserver.UnaryRecoveryInterceptor,
				grpcserver.UnaryClientInfoInterceptor,
				grpcserver.UnaryDomainInterceptor(cfg.Service.Name),
				grpcserver.UnaryTelemetryInterceptor(telemetryManager),
				grpcserver.UnaryLoggingInterceptor,
				grpcserver.UnaryErrorsInterceptor,
				controllerInterceptor.UnaryHandle,
				authInterceptor.UnaryHandle,
			),
			grpcservercore.WithChainStreamInterceptor(
				grpcserver.StreamRecoveryInterceptor,
				grpcserver.StreamContextInterceptor,
				grpcserver.StreamDomainInterceptor(cfg.Service.Name),
				grpcserver.StreamTelemetryInterceptor(telemetryManager),
				grpcserver.StreamLoggingInterceptor,
				grpcserver.StreamErrorsInterceptor,
				controllerInterceptor.StreamHandle,
				authInterceptor.StreamHandle,
			),
			grpcservercore.WithConnectionTimeout(cfg.GRPCServer.ConnectionTimeout),
			grpcservercore.WithMaxHeaderListSize(DefaultGRPCServerMaxHeaderListSize),
			grpcservercore.WithHeaderTableSize(cfg.GRPCServer.HeaderTableSize),
			grpcservercore.WithNumStreamWorkers(cfg.GRPCServer.NumStreamWorkers),
			grpcservercore.WithWaitForHandlers(DefaultGRPCServerWaitForHandlers),
		),
	)
	if err != nil {
		return nil, fmt.Errorf("init grpc server: %w", err)
	}

	// Enable reflection
	if cfg.GRPCServer.Reflection {
		manager.EnableReflection()
	}

	return manager, nil
}

func newGRPCHealthServer(
	grpcServerManager grpcserver.Manager,
) (*health.Server, error) {
	server := health.NewServer()

	healthpb.RegisterHealthServer(
		grpcServerManager.Core(),
		server,
	)

	server.SetServingStatus(
		"",
		healthpb.HealthCheckResponse_NOT_SERVING,
	)

	return server, nil
}

func newAuditClient(
	cfg *Config,
	messmanager *messmanager,
) (auditclient.Client, error) {
	client, err := auditclient.Init(
		&auditclient.Options{
			MessagingManager: messmanager.service,
			ServiceToken:     cfg.Service.Token,
		},
	)
	if err != nil {
		return nil, fmt.Errorf("init audit client %w", err)
	}

	return client, nil
}

// Controller

func newControllerClientWorker(
	cfg *Config,
	opts *Options,
	telemetryManager telemetry.Manager,
) (controllerclientworker.Worker, error) {
	// Create client manager
	clientManager, err := grpcclient.New(
		cfg.Controller.Server,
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
		return nil, fmt.Errorf("new controller instances grpc client manager: %w", err)
	}

	// Create client worker
	clientWorker, err := controllerclientworker.Init(
		&controllerclientworker.Options{
			ClientManager: clientManager,
			Token:         cfg.Controller.Token,
			Name:          opts.Name,
			Version:       opts.Version,
			ServiceDescriptors: []protoreflect.FileDescriptor{
				registryservicev1.File_microcore_registry_service_v1_services_proto,
				registryservicev1.File_microcore_registry_service_v1_actions_proto,
				registryservicev1.File_microcore_registry_service_v1_instances_proto,
				registryservicev1.File_microcore_registry_service_v1_methods_proto,

				registryservicev1.File_microcore_registry_service_v1_cluster_endpoints_proto,
				registryservicev1.File_microcore_registry_service_v1_clusters_proto,
				registryservicev1.File_microcore_registry_service_v1_cors_policies_proto,
				registryservicev1.File_microcore_registry_service_v1_listeners_proto,
				registryservicev1.File_microcore_registry_service_v1_routes_proto,
				registryservicev1.File_microcore_registry_service_v1_tls_certificates_proto,
				registryservicev1.File_microcore_registry_service_v1_tls_profiles_proto,
				registryservicev1.File_microcore_registry_service_v1_virtual_hosts_proto,
			},
			Host:     cfg.Controller.InstranceAdverise.Host,
			Port:     cfg.Controller.InstranceAdverise.Port,
			System:   false,
			Platform: true,
		},
	)
	if err != nil {
		return nil, fmt.Errorf("init controller client worker: %w", err)
	}

	return clientWorker, nil
}

func newControllerInterceptorMethods(
	ctx context.Context,
	messmanager *messmanager,
) (controllergrpcinterceptormethods.Methods, error) {
	methods, err := controllergrpcinterceptormethods.Init(
		ctx,
		&controllergrpcinterceptormethods.Options{
			MessagingManager: messmanager.controller,
		},
	)
	if err != nil {
		return nil, fmt.Errorf("init controller grpc interceptor methods: %w", err)
	}

	return methods, nil
}

// Auth

func newAuthTokensLocalCache(
	redisManager redis.Manager,
) (tokenscachelocalop.Local, error) {
	adapter, err := tokenscachelocaloa.Init(
		&tokenscachelocaloa.Options{},
	)
	if err != nil {
		return nil, fmt.Errorf("init tokens local cache outbound adapter: %w", err)
	}
	return adapter, nil
}

func newAuthTokensDistributedCache(
	redisManager redis.Manager,
) (tokenscachedistributedop.Distributed, error) {
	adapter, err := tokenscachedistributedoa.Init(
		&tokenscachedistributedoa.Options{
			RedisManager: redisManager,
		},
	)
	if err != nil {
		return nil, fmt.Errorf("init tokens distributed cache outbound adapter: %w", err)
	}
	return adapter, nil
}

func newAuthTokensProjection(
	ctx context.Context,
	messmanager *messmanager,
) (tokensprojectionop.Projection, error) {
	repository, err := tokensprojectionoa.Init(
		ctx,
		&tokensprojectionoa.Options{
			MessagingManager: messmanager.auth,
		},
	)
	if err != nil {
		return nil, fmt.Errorf("init auth tokens projection: %w", err)
	}
	return repository, nil
}

func newAuthTokensValidator(
	localCache tokenscachelocalop.Local,
	distrCache tokenscachedistributedop.Distributed,
	projection tokensprojectionop.Projection,
) (tokensvalidatorop.Validator, error) {
	adapter, err := tokensvalidatorjwtoa.Init(
		&tokensvalidatorjwtoa.Options{
			LocalCache: localCache,
			DistrCache: distrCache,
			Projection: projection,
		},
	)
	if err != nil {
		return nil, fmt.Errorf("init tokens validator outbound adapter: %w", err)
	}
	return adapter, nil
}

func newAuthAuthorizerRoles(
	ctx context.Context,
	messmanager *messmanager,
) (authroles.Roles, error) {
	roles, err := authroles.Init(
		ctx,
		&authroles.Options{
			MessagingManager: messmanager.auth,
		},
	)
	if err != nil {
		return nil, fmt.Errorf("init auth authorizer roles: %w", err)
	}
	return roles, nil
}

func newAuthAuthorizerPolicies(
	ctx context.Context,
	messmanager *messmanager,
) (authpolicies.Policies, error) {
	policies, err := authpolicies.Init(
		ctx,
		&authpolicies.Options{
			MessagingManager: messmanager.auth,
		},
	)
	if err != nil {
		return nil, fmt.Errorf("init auth authorizer policies: %w", err)
	}
	return policies, nil
}

func newAuthAuthorizer(
	validator tokensvalidatorop.Validator,
	authroles authroles.Roles,
	authpolicies authpolicies.Policies,
	telemetryManager telemetry.Manager,
) (authauthorizer.Authorizer, error) {
	authorizer, err := authauthorizer.Init(
		&authauthorizer.Options{
			Validator: validator,
			Roles:     authroles,
			Policies:  authpolicies,
			Telemetry: telemetryManager,
		},
	)
	if err != nil {
		return nil, fmt.Errorf("init auth authorizer: %w", err)
	}

	return authorizer, nil
}

// Outbound adapter

func newServicesRepositoryOutboundAdapter(
	postgresManager postgres.Manager,
) (servicesrepoop.Repository, error) {
	adapter, err := servicesrepopostgresoa.Init(
		&servicesrepopostgresoa.Options{
			PostgresManager: postgresManager,
		},
	)
	if err != nil {
		return nil, fmt.Errorf("init services repository outbound adapter: %w", err)
	}
	return adapter, nil
}

func newActionsRepositoryOutboundAdapter(
	postgresManager postgres.Manager,
) (actionsrepoop.Repository, error) {
	adapter, err := actionsrepopostgresoa.Init(
		&actionsrepopostgresoa.Options{
			PostgresManager: postgresManager,
		},
	)
	if err != nil {
		return nil, fmt.Errorf("init actions repository outbound adapter: %w", err)
	}
	return adapter, nil
}

func newInstancesRepositoryOutboundAdapter(
	postgresManager postgres.Manager,
) (instancesrepoop.Repository, error) {
	adapter, err := instancesrepopostgresoa.Init(
		&instancesrepopostgresoa.Options{
			PostgresManager: postgresManager,
		},
	)
	if err != nil {
		return nil, fmt.Errorf("init instances repository outbound adapter: %w", err)
	}
	return adapter, nil
}

func newMethodsRepositoryOutboundAdapter(
	postgresManager postgres.Manager,
) (methodsrepoop.Repository, error) {
	adapter, err := methodsrepopostgresoa.Init(
		&methodsrepopostgresoa.Options{
			PostgresManager: postgresManager,
		},
	)
	if err != nil {
		return nil, fmt.Errorf("init methods repository outbound adapter: %w", err)
	}
	return adapter, nil
}

func newClusterEndpointsRepositoryOutboundAdapter(
	postgresManager postgres.Manager,
) (clusterendpointsrepoop.Repository, error) {
	adapter, err := clusterendpointsrepopostgresoa.Init(
		&clusterendpointsrepopostgresoa.Options{
			PostgresManager: postgresManager,
		},
	)
	if err != nil {
		return nil, fmt.Errorf("init cluster endpoints repository outbound adapter: %w", err)
	}
	return adapter, nil
}

func newClustersRepositoryOutboundAdapter(
	postgresManager postgres.Manager,
) (clustersrepoop.Repository, error) {
	adapter, err := clustersrepopostgresoa.Init(
		&clustersrepopostgresoa.Options{
			PostgresManager: postgresManager,
		},
	)
	if err != nil {
		return nil, fmt.Errorf("init clusters repository outbound adapter: %w", err)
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

func newRoutesRepositoryOutboundAdapter(
	postgresManager postgres.Manager,
) (routesrepoop.Repository, error) {
	adapter, err := routesrepopostgresoa.Init(
		&routesrepopostgresoa.Options{
			PostgresManager: postgresManager,
		},
	)
	if err != nil {
		return nil, fmt.Errorf("init routes repository outbound adapter: %w", err)
	}
	return adapter, nil
}

func newTLSCertificatesRepositoryOutboundAdapter(
	postgresManager postgres.Manager,
) (tlscertificatesrepoop.Repository, error) {
	adapter, err := tlscertificatesrepopostgresoa.Init(
		&tlscertificatesrepopostgresoa.Options{
			PostgresManager: postgresManager,
		},
	)
	if err != nil {
		return nil, fmt.Errorf("init tls certificates repository outbound adapter: %w", err)
	}
	return adapter, nil
}

func newTLSProfilesRepositoryOutboundAdapter(
	postgresManager postgres.Manager,
) (tlsprofilesrepoop.Repository, error) {
	adapter, err := tlsprofilesrepopostgresoa.Init(
		&tlsprofilesrepopostgresoa.Options{
			PostgresManager: postgresManager,
		},
	)
	if err != nil {
		return nil, fmt.Errorf("init tls profiles repository outbound adapter: %w", err)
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

func newServicesService(
	servicesRepository servicesrepoop.Repository,
) (servicesip.Services, error) {
	// Create service
	service, err := servicess.Init(
		&servicess.Options{
			Repository: servicesRepository,
		},
	)
	if err != nil {
		return nil, fmt.Errorf("init services service: %w", err)
	}

	return service, nil
}

func newActionsService(
	actionsRepository actionsrepoop.Repository,
) (actionsip.Actions, error) {
	// Create service
	service, err := actionss.Init(
		&actionss.Options{
			Repository: actionsRepository,
		},
	)
	if err != nil {
		return nil, fmt.Errorf("init actions service: %w", err)
	}

	return service, nil
}

func newInstancesService(
	servicesRepository servicesrepoop.Repository,
	actionsRepository actionsrepoop.Repository,
	instancesRepository instancesrepoop.Repository,
	methodsRepository methodsrepoop.Repository,
) (instancesip.Instances, error) {
	// Create service
	service, err := instancess.Init(
		&instancess.Options{
			ServicesRepository:  servicesRepository,
			ActionsRepository:   actionsRepository,
			InstancesRepository: instancesRepository,
			MethodsRepository:   methodsRepository,
			XDSSync:             nil,
			MessagingManager:    nil,
		},
	)
	if err != nil {
		return nil, fmt.Errorf("init instances service: %w", err)
	}

	return service, nil
}

func newMethodsService(
	methodsRepository methodsrepoop.Repository,
) (methodsip.Methods, error) {
	// Create service
	service, err := methodss.Init(
		&methodss.Options{
			Repository: methodsRepository,
		},
	)
	if err != nil {
		return nil, fmt.Errorf("init methods service: %w", err)
	}

	return service, nil
}

func newClusterEndpointsService(
	repository clusterendpointsrepoop.Repository,
	xdsSync xdssyncop.Sync,
) (clusterendpointsip.ClusterEndpoints, error) {
	service, err := clusterendpointss.Init(
		&clusterendpointss.Options{
			Repository: repository,
			XDSSync:    xdsSync,
		},
	)
	if err != nil {
		return nil, fmt.Errorf("init cluster endpoints service: %w", err)
	}
	return service, nil
}

func newClustersService(
	repository clustersrepoop.Repository,
	xdsSync xdssyncop.Sync,
) (clustersip.Clusters, error) {
	service, err := clusterss.Init(
		&clusterss.Options{
			Repository: repository,
			XDSSync:    xdsSync,
		},
	)
	if err != nil {
		return nil, fmt.Errorf("init clusters service: %w", err)
	}
	return service, nil
}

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

func newRoutesService(
	repository routesrepoop.Repository,
	xdsSync xdssyncop.Sync,
) (routesip.Routes, error) {
	service, err := routess.Init(
		&routess.Options{
			Repository: repository,
			XDSSync:    xdsSync,
		},
	)
	if err != nil {
		return nil, fmt.Errorf("init routes service: %w", err)
	}
	return service, nil
}

func newTLSCertificatesService(
	repository tlscertificatesrepoop.Repository,
	xdsSync xdssyncop.Sync,
) (tlscertificatesip.TLSCertificates, error) {
	service, err := tlscertificatess.Init(
		&tlscertificatess.Options{
			Repository: repository,
			XDSSync:    xdsSync,
		},
	)
	if err != nil {
		return nil, fmt.Errorf("init tls certificates service: %w", err)
	}
	return service, nil
}

func newTLSProfilesService(
	repository tlsprofilesrepoop.Repository,
	xdsSync xdssyncop.Sync,
) (tlsprofilesip.TLSProfiles, error) {
	service, err := tlsprofiless.Init(
		&tlsprofiless.Options{
			Repository: repository,
			XDSSync:    xdsSync,
		},
	)
	if err != nil {
		return nil, fmt.Errorf("init tls profiles service: %w", err)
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

// GRPC handler

func newServicesGRPCHandler(
	service servicesip.Services,
) (registryservicev1.ServicesServiceServer, error) {
	h, err := servicesgrpcv1a.Init(
		&servicesgrpcv1a.Options{
			Service: service,
		},
	)
	if err != nil {
		return nil, fmt.Errorf("init services grpc handler: %w", err)
	}
	return h, nil
}

func newActionsGRPCHandler(
	service actionsip.Actions,
) (registryservicev1.ActionsServiceServer, error) {
	h, err := actionsgrpcv1a.Init(
		&actionsgrpcv1a.Options{
			Service: service,
		},
	)
	if err != nil {
		return nil, fmt.Errorf("init actions grpc handler: %w", err)
	}
	return h, nil
}

func newInstancesGRPCHandler(
	service instancesip.Instances,
) (registryservicev1.InstancesServiceServer, error) {
	h, err := instancesgrpcv1a.Init(
		&instancesgrpcv1a.Options{
			Service: service,
		},
	)
	if err != nil {
		return nil, fmt.Errorf("init instances grpc handler: %w", err)
	}
	return h, nil
}

func newMethodsGRPCHandler(
	service methodsip.Methods,
) (registryservicev1.MethodsServiceServer, error) {
	h, err := methodsgrpcv1a.Init(
		&methodsgrpcv1a.Options{
			Service: service,
		},
	)
	if err != nil {
		return nil, fmt.Errorf("init methods grpc handler: %w", err)
	}
	return h, nil
}

func newClusterEndpointsGRPCHandler(
	auditClient auditclient.Client,
	service clusterendpointsip.ClusterEndpoints,
) (registryservicev1.ClusterEndpointsServiceServer, error) {
	h, err := clusterendpointsgrpcv1a.Init(
		&clusterendpointsgrpcv1a.Options{
			AuditClient: auditClient,
			Service:     service,
		},
	)
	if err != nil {
		return nil, fmt.Errorf("init cluster endpoints grpc handler: %w", err)
	}
	return h, nil
}

func newClustersGRPCHandler(
	auditClient auditclient.Client,
	service clustersip.Clusters,
) (registryservicev1.ClustersServiceServer, error) {
	h, err := clustersgrpcv1a.Init(
		&clustersgrpcv1a.Options{
			AuditClient: auditClient,
			Service:     service,
		},
	)
	if err != nil {
		return nil, fmt.Errorf("init clusters grpc handler: %w", err)
	}
	return h, nil
}

func newCORSPoliciesGRPCHandler(
	auditClient auditclient.Client,
	service corspoliciesip.CORSPolicies,
) (registryservicev1.CORSPoliciesServiceServer, error) {
	h, err := corspoliciesgrpcv1a.Init(
		&corspoliciesgrpcv1a.Options{
			AuditClient: auditClient,
			Service:     service,
		},
	)
	if err != nil {
		return nil, fmt.Errorf("init cors policies grpc handler: %w", err)
	}
	return h, nil
}

func newListenersGRPCHandler(
	auditClient auditclient.Client,
	service listenersip.Listeners,
) (registryservicev1.ListenersServiceServer, error) {
	h, err := listenersgrpcv1a.Init(
		&listenersgrpcv1a.Options{
			AuditClient: auditClient,
			Service:     service,
		},
	)
	if err != nil {
		return nil, fmt.Errorf("init listeners grpc handler: %w", err)
	}
	return h, nil
}

func newRoutesGRPCHandler(
	auditClient auditclient.Client,
	service routesip.Routes,
) (registryservicev1.RoutesServiceServer, error) {
	h, err := routesgrpcv1a.Init(
		&routesgrpcv1a.Options{
			AuditClient: auditClient,
			Service:     service,
		},
	)
	if err != nil {
		return nil, fmt.Errorf("init routes grpc handler: %w", err)
	}
	return h, nil
}

func newTLSCertificatesGRPCHandler(
	auditClient auditclient.Client,
	service tlscertificatesip.TLSCertificates,
) (registryservicev1.TLSCertificatesServiceServer, error) {
	h, err := tlscertificatesgrpcv1a.Init(
		&tlscertificatesgrpcv1a.Options{
			AuditClient: auditClient,
			Service:     service,
		},
	)
	if err != nil {
		return nil, fmt.Errorf("init tls certificates grpc handler: %w", err)
	}
	return h, nil
}

func newTLSProfilesGRPCHandler(
	auditClient auditclient.Client,
	service tlsprofilesip.TLSProfiles,
) (registryservicev1.TLSProfilesServiceServer, error) {
	h, err := tlsprofilesgrpcv1a.Init(
		&tlsprofilesgrpcv1a.Options{
			AuditClient: auditClient,
			Service:     service,
		},
	)
	if err != nil {
		return nil, fmt.Errorf("init tls profiles grpc handler: %w", err)
	}
	return h, nil
}

func newVirtualHostsGRPCHandler(
	auditClient auditclient.Client,
	service virtualhostsip.VirtualHosts,
) (registryservicev1.VirtualHostsServiceServer, error) {
	h, err := virtualhostsgrpcv1a.Init(
		&virtualhostsgrpcv1a.Options{
			AuditClient: auditClient,
			Service:     service,
		},
	)
	if err != nil {
		return nil, fmt.Errorf("init virtual hosts grpc handler: %w", err)
	}
	return h, nil
}

// GRPC interceptor

func newAuthGRPCInterceptor(
	authorizer authauthorizer.Authorizer,
) (authgrpcinterceptor.Interceptor, error) {
	interceptor, err := authgrpcinterceptor.Init(
		&authgrpcinterceptor.Options{
			Authorizer: authorizer,
		},
	)
	if err != nil {
		return nil, fmt.Errorf("init auth grpc interceptor: %w", err)
	}

	return interceptor, nil
}

func newControllerGRPCInterceptor(
	methods controllergrpcinterceptormethods.Methods,
) (controllergrpcinterceptor.Interceptor, error) {
	interceptor, err := controllergrpcinterceptor.Init(
		&controllergrpcinterceptor.Options{
			Methods: methods,
		},
	)
	if err != nil {
		return nil, fmt.Errorf("init controller grpc interceptor: %w", err)
	}

	return interceptor, nil
}

func newServer(
	config *Config,
	opts *Options,
	logger *slog.Logger,
	grpcServerManager grpcserver.Manager,
	grpcHealthServer *health.Server,
	controllerWorker controllerclientworker.Worker,
	// GRPC handlers
	servicesGRPCHandler registryservicev1.ServicesServiceServer,
	actionsGRPCHandler registryservicev1.ActionsServiceServer,
	instancesGRPCHandler registryservicev1.InstancesServiceServer,
	methodsGRPCHandler registryservicev1.MethodsServiceServer,
	clusterEndpointsGRPCHandler registryservicev1.ClusterEndpointsServiceServer,
	clustersGRPCHandler registryservicev1.ClustersServiceServer,
	corsPoliciesGRPCHandler registryservicev1.CORSPoliciesServiceServer,
	listenersGRPCHandler registryservicev1.ListenersServiceServer,
	routesGRPCHandler registryservicev1.RoutesServiceServer,
	tlsCertificatesGRPCHandler registryservicev1.TLSCertificatesServiceServer,
	tlsProfilesGRPCHandler registryservicev1.TLSProfilesServiceServer,
	virtualHostsGRPCHandler registryservicev1.VirtualHostsServiceServer,
) *Server {
	return &Server{
		Config:  config,
		Options: opts,
		Logger:  logger,
		Controller: &Controller{
			Worker: controllerWorker,
		},
		Transport: &Transport{
			GRPC: &GRPCTransport{
				ServerManager: grpcServerManager,
				HealthServer:  grpcHealthServer,
				Handler: &GRPCTransportHandler{
					Services:         servicesGRPCHandler,
					Actions:          actionsGRPCHandler,
					Instances:        instancesGRPCHandler,
					Methods:          methodsGRPCHandler,
					ClusterEndpoints: clusterEndpointsGRPCHandler,
					Clusters:         clustersGRPCHandler,
					CORSPolicies:     corsPoliciesGRPCHandler,
					Listeners:        listenersGRPCHandler,
					Routes:           routesGRPCHandler,
					TLSCertificates:  tlsCertificatesGRPCHandler,
					TLSProfiles:      tlsProfilesGRPCHandler,
					VirtualHosts:     virtualHostsGRPCHandler,
				},
			},
		},
	}
}
