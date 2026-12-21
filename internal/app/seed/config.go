// Copyright (c) 2026 Microcore (https://microcore.dev)
// Licensed under the MIT License. See LICENSE file for details.

package seed

import (
	"go.microcore.dev/runtime/config/env"
	"go.microcore.dev/runtime/shutdown"
)

const (
	// DefaultServiceName is the default name of the seed service.
	DefaultServiceName = "microcore.dev/service/registry/seed"

	// DefaultServiceRoleID is the unique identifier for the system service role.
	DefaultServiceRoleID = "registry-service"

	// DefaultServiceRoleName is the display name for the system service role.
	DefaultServiceRoleName = "Registry service"

	// DefaultServiceRoleDesc provides a detailed description of the system service role.
	DefaultServiceRoleDesc = "A system service role required for the operation of the service.  " +
		"This role includes the minimal set of permissions necessary for the service to function correctly."

	// DefaultServiceTokenName is the unique name for the system service token.
	DefaultServiceTokenName = "registry-service"

	// DefaultServiceTokenDesc provides a detailed description of the system service token.
	DefaultServiceTokenDesc = "A system token required for the service to operate. This token includes " +
		"the minimal set of permissions necessary for the service to function correctly. It is issued only " +
		"once, cannot be viewed again, and must be kept strictly confidential."

	// DefaultListenerHTTPPort is the default http port.
	DefaultListenerHTTPPort = uint32(8080)

	// DefaultListenerGRPCPort is the default grpc port.
	DefaultListenerGRPCPort = uint32(8081)

	// Telemetry

	// DefaultTelemetryEnabled is the default value for enabling telemetry.
	DefaultTelemetryEnabled = false

	// DefaultTelemetryServer is the default telemetry server address.
	DefaultTelemetryServer = "localhost:4317"

	// Redis

	// DefaultRedisAddr is the default Redis address.
	DefaultRedisAddr = "localhost:6379"

	// DefaultRedisPassword is the default Redis password.
	DefaultRedisPassword = "password"

	// DefaultRedisDB is the default Redis database number.
	DefaultRedisDB = 0

	// Postgres

	// DefaultPostgresHost is the default Postgres host.
	DefaultPostgresHost = "localhost"

	// DefaultPostgresPort is the default Postgres port.
	DefaultPostgresPort = "5432"

	// DefaultPostgresUser is the default Postgres user.
	DefaultPostgresUser = "postgres"

	// DefaultPostgresPassword is the default Postgres password.
	DefaultPostgresPassword = "password"

	// DefaultPostgresDB is the default Postgres database name.
	DefaultPostgresDB = "postgres"

	// DefaultPostgresSSL is the default Postgres SSL mode.
	DefaultPostgresSSL = "disable"

	// Auth

	// DefaultAuthServiceServer is the default auth service server endpoint.
	DefaultAuthServiceServer = "localhost:8080"
)

type (
	// Config defines the seed configuration.
	Config struct {
		Service   *ConfigService
		Listener  *ListenerConfig
		Telemetry *TelemetryConfig
		Redis     *RedisConfig
		Postgres  *PostgresConfig
		Admin     *ConfigAdmin
		Auth      *ConfigAuth
	}

	// ListenerConfig contains listener configuration.
	ListenerConfig struct {
		HTTPPort uint32
		GRPCPort uint32
	}

	// ConfigService contains service configuration.
	ConfigService struct {
		Name      string
		RoleID    string
		RoleName  string
		RoleDesc  string
		TokenName string
		TokenDesc string
	}

	// TelemetryConfig defines the telemetry configuration.
	TelemetryConfig struct {
		Enabled bool
		Server  string
	}

	// RedisConfig defines the Redis configuration.
	RedisConfig struct {
		Addr     string
		Password string
		DB       int
	}

	// PostgresConfig defines the Postgres configuration.
	PostgresConfig struct {
		Host     string
		Port     string
		User     string
		Password string
		DB       string
		SSL      string
	}

	// ConfigAdmin contains admin configuration.
	ConfigAdmin struct {
		Token string
	}

	// ConfigAuth contains authentication configuration.
	ConfigAuth struct {
		ServiceServer string
	}
)

// NewConfig creates and validates a seed configuration.
//
//nolint:funlen // need ref
func NewConfig() (*Config, error) {
	var err error

	config := &Config{
		Service: &ConfigService{
			Name: env.StrDefault(
				"SERVICE_NAME",
				DefaultServiceName,
			),
			RoleID: env.StrDefault(
				"SERVICE_ROLE_ID",
				DefaultServiceRoleID,
			),
			RoleName: env.StrDefault(
				"SERVICE_ROLE_NAME",
				DefaultServiceRoleName,
			),
			RoleDesc: env.StrDefault(
				"SERVICE_ROLE_DESC",
				DefaultServiceRoleDesc,
			),
			TokenName: env.StrDefault(
				"SERVICE_TOKEN_NAME",
				DefaultServiceTokenName,
			),
			TokenDesc: env.StrDefault(
				"SERVICE_TOKEN_DESC",
				DefaultServiceTokenDesc,
			),
		},
		Listener: &ListenerConfig{
			HTTPPort: env.Uint32Default(
				"DEFAULT_LISTENER_HTTP_PORT",
				DefaultListenerHTTPPort,
			),
			GRPCPort: env.Uint32Default(
				"DEFAULT_LISTENER_GRPC_PORT",
				DefaultListenerGRPCPort,
			),
		},
		Telemetry: &TelemetryConfig{
			Enabled: env.BoolDefault(
				"TELEMETRY_ENABLED",
				DefaultTelemetryEnabled,
			),
			Server: env.StrDefault(
				"TELEMETRY_SERVER",
				DefaultTelemetryServer,
			),
		},
		Redis: &RedisConfig{
			Addr:     env.StrDefault("REDIS_ADDR", DefaultRedisAddr),
			Password: env.StrDefault("REDIS_PASSWORD", DefaultRedisPassword),
			DB:       env.IntDefault("REDIS_DB", DefaultRedisDB),
		},
		Postgres: &PostgresConfig{
			Host:     env.StrDefault("POSTGRES_HOST", DefaultPostgresHost),
			Port:     env.StrDefault("POSTGRES_PORT", DefaultPostgresPort),
			User:     env.StrDefault("POSTGRES_USER", DefaultPostgresUser),
			Password: env.StrDefault("POSTGRES_PASSWORD", DefaultPostgresPassword),
			DB:       env.StrDefault("POSTGRES_DB", DefaultPostgresDB),
			SSL:      env.StrDefault("POSTGRES_SSL", DefaultPostgresSSL),
		},
		Admin: &ConfigAdmin{
			Token: "",
		},
		Auth: &ConfigAuth{
			ServiceServer: env.StrDefault(
				"AUTH_SERVICE_SERVER",
				DefaultAuthServiceServer,
			),
		},
	}

	// Admin token

	if config.Admin.Token, err = env.Str("ADMIN_TOKEN"); err != nil {
		return nil, newConfigError(err)
	}

	return config, nil
}

// newConfigError wraps a configuration error as a shutdown exit reason.
func newConfigError(err error) error {
	return shutdown.NewExitReason(
		shutdown.ExitConfigError,
		err,
	)
}
