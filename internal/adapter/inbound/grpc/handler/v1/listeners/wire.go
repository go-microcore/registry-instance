//go:build wireinject

// Copyright (c) 2026 Microcore (https://microcore.dev)
// Licensed under the MIT License. See LICENSE file for details.

package listeners

import (
	"log/slog"

	"github.com/google/wire"
	auditclient "go.microcore.dev/audit-sdk/client"
	"go.microcore.dev/controller-service/pkg/port/inbound/listeners"
	registryservicev1 "go.microcore.dev/registry-contract/gen/microcore/registry/service/v1"
	"go.microcore.dev/runtime/log"
)

type Options struct {
	AuditClient auditclient.Client
	Service     listeners.Listeners
}

func Init(opts *Options) (registryservicev1.ListenersServiceServer, error) {
	wire.Build(
		newLogger,
		newHandler,
	)

	return nil, nil
}

func newLogger() *slog.Logger {
	return log.New("adapter/inbound/grpc/handler/v1/listeners")
}

func newHandler(
	opts *Options,
	logger *slog.Logger,
) registryservicev1.ListenersServiceServer {
	return NewAdapter(
		&AdapterConfig{
			Logger:      logger,
			Service:     opts.Service,
			AuditClient: opts.AuditClient,
		},
	)
}
