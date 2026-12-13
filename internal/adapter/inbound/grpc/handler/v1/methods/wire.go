//go:build wireinject

// Copyright (c) 2026 Microcore (https://microcore.dev)
// Licensed under the MIT License. See LICENSE file for details.

package methods

import (
	"log/slog"

	"github.com/google/wire"
	"go.microcore.dev/controller-service/pkg/port/inbound/methods"
	registryservicev1 "go.microcore.dev/registry-contract/gen/microcore/registry/service/v1"
	"go.microcore.dev/runtime/log"
)

type Options struct {
	Service methods.Methods
}

func Init(opts *Options) (registryservicev1.MethodsServiceServer, error) {
	wire.Build(
		newLogger,
		newHandler,
	)
	return nil, nil
}

func newLogger() *slog.Logger {
	return log.New("adapter/inbound/grpc/handler/v1/methods")
}

func newHandler(
	opts *Options,
	logger *slog.Logger,
) registryservicev1.MethodsServiceServer {
	return NewAdapter(
		&AdapterConfig{
			Logger:  logger,
			Service: opts.Service,
		},
	)
}
