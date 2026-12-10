# Microcore Registry Instance

[![Build](https://github.com/go-microcore/registry-instance/actions/workflows/release.yaml/badge.svg)](https://github.com/go-microcore/registry-instance/actions/workflows/release.yaml)
[![License: MIT](https://img.shields.io/badge/License-MIT-yellow.svg)](https://opensource.org/licenses/MIT)
[![Docker Pulls](https://img.shields.io/docker/pulls/microcorelab/registry-instance.svg)](https://hub.docker.com/r/microcorelab/registry-instance)

> **⚠️ Release Candidate — Not Production Ready**
>
> This project is currently in Release Candidate (RC) status and is not yet recommended for production use. The core architecture and public APIs are established, but the project is still undergoing production hardening, including further testing, operational validation, and refinement of edge cases. The current release is intended for evaluation, development, experimentation, and early adoption. Production readiness is planned for a future stable release.

Registry Instance provides administrative management of the Microcore Controller. It exposes APIs for searching registered services, instances, methods, and actions. It maintains the structured catalog of service metadata and capabilities, including the relationships between services, their instances, and registered methods. Registry provides a dedicated protected API for managing Controller data, with all operations requiring multi-factor authentication.

## Features

- Service management
- Instance management
- Method management
- Action management

## Documentation

[https://microcore.dev/services/registry/instance](https://microcore.dev/services/registry/instance)

## License

This project is licensed under the terms of the [MIT License](LICENSE).

Copyright © 2026 Microcore