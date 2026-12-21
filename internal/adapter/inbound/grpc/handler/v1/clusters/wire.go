// Copyright (c) 2026 Microcore (https://microcore.dev)
// Licensed under the MIT License. See LICENSE file for details.

//go:build wireinject

package clusters

import (
	"log/slog"

	"github.com/google/wire"
	auditclient "go.microcore.dev/audit-sdk/client"
	"go.microcore.dev/controller-service/pkg/port/inbound/clusters"
	registryservicev1 "go.microcore.dev/registry-contract/gen/microcore/registry/service/v1"
	"go.microcore.dev/runtime/log"
)

type Options struct {
	AuditClient auditclient.Client
	Service     clusters.Clusters
}

func Init(opts *Options) (registryservicev1.ClustersServiceServer, error) {
	wire.Build(
		newLogger,
		newHandler,
	)

	return nil, nil
}

func newLogger() *slog.Logger {
	return log.New("adapter/inbound/grpc/handler/v1/clusters")
}

func newHandler(
	opts *Options,
	logger *slog.Logger,
) registryservicev1.ClustersServiceServer {
	return NewAdapter(
		&AdapterConfig{
			Logger:      logger,
			Service:     opts.Service,
			AuditClient: opts.AuditClient,
		},
	)
}
