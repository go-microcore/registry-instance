# Microcore Registry Instance

[![Build](https://github.com/go-microcore/registry-instance/actions/workflows/release.yaml/badge.svg)](https://github.com/go-microcore/registry-instance/actions/workflows/release.yaml)
[![License: MIT](https://img.shields.io/badge/License-MIT-yellow.svg)](https://opensource.org/licenses/MIT)
[![Docker Pulls](https://img.shields.io/docker/pulls/microcorelab/registry-instance.svg)](https://hub.docker.com/r/microcorelab/registry-instance)

> **⚠️ Release Candidate — Not Production Ready**
>
> This project is currently in Release Candidate (RC) status and is not yet recommended for production use. The core architecture and public APIs are established, but the project is still undergoing production hardening, including further testing, operational validation, and refinement of edge cases. The current release is intended for evaluation, development, experimentation, and early adoption. Production readiness is planned for a future stable release.

Registry Instance provides service catalog and Gateway configuration management within the Microcore platform. It exposes APIs for searching registered services, instances, methods, and actions, maintaining a structured catalog of service metadata and capabilities, including relationships between services, their instances, and registered methods.

Registry also provides APIs for managing Gateway resources, including listeners, virtual hosts, routes, clusters, cluster endpoints, CORS policies, TLS profiles, and certificates.

Registry exposes read-only APIs for accessing catalog information, along with dedicated protected APIs for administrative management of service catalog data and Gateway resources.

Registry operates separately from the Microcore Controller: it manages the service catalog and Gateway configuration, while the Controller handles service registration, instance monitoring, service discovery, and synchronization of Gateway configuration with Envoy through xDS.

## Features

- Service management
  - Search and retrieve registered services
  - Maintain service metadata and version information
  - Track service capabilities and contract definitions
  - Provide access to service-related information
- Instance management
  - Search and retrieve service instances
  - Maintain instance metadata and registration information
  - Track relationships between services and their instances
  - Provide instance information for service discovery
- Method management
  - Search and retrieve registered service methods
  - Maintain method metadata and Protobuf contract definitions
  - Track method names, input and output types, and service associations
  - Provide method information for API discovery
- Action management
  - Search and retrieve registered service actions
  - Maintain action metadata and associated service methods
  - Track relationships between actions, services, and methods
  - Provide action information for service capability discovery
- Gateway management
  - Manage listeners and virtual hosts
  - Configure routes and upstream clusters
  - Manage cluster endpoints and load balancing settings
  - Configure CORS policies
  - Manage TLS profiles and certificates
  - Validate and maintain Gateway configuration resources
  - Provide APIs for retrieving and managing Gateway configuration

## Documentation

[https://microcore.dev/services/registry/instance](https://microcore.dev/services/registry/instance)

## License

This project is licensed under the terms of the [MIT License](LICENSE).

Copyright © 2026 Microcore