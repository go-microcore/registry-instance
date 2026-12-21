// Copyright (c) 2026 Microcore (https://microcore.dev)
// Licensed under the MIT License. See LICENSE file for details.

package tls_certificates

import (
	"context"
	"fmt"
	"log/slog"

	"github.com/google/uuid"
	auditclient "go.microcore.dev/audit-sdk/client"
	"go.microcore.dev/controller-service/pkg/domain"
	"go.microcore.dev/controller-service/pkg/port/inbound/tls_certificates"
	registryservicev1 "go.microcore.dev/registry-contract/gen/microcore/registry/service/v1"
	"google.golang.org/protobuf/types/known/emptypb"
	"google.golang.org/protobuf/types/known/timestamppb"
)

type (
	// AdapterConfig provides TLS certificates gRPC adapter handler configuration.
	AdapterConfig struct {
		Logger      *slog.Logger
		Service     tls_certificates.TLSCertificates
		AuditClient auditclient.Client
	}

	// Adapter handles TLS certificates gRPC requests.
	Adapter struct {
		registryservicev1.UnimplementedTLSCertificatesServiceServer
		logger      *slog.Logger
		service     tls_certificates.TLSCertificates
		auditClient auditclient.Client
	}
)

// NewAdapter creates a new instance of the adapter.
func NewAdapter(config *AdapterConfig) registryservicev1.TLSCertificatesServiceServer {
	return &Adapter{
		logger:      config.Logger,
		service:     config.Service,
		auditClient: config.AuditClient,
	}
}

// CreateTLSCertificate creates a new TLS certificate from the request data.
func (a *Adapter) CreateTLSCertificate(
	ctx context.Context,
	req *registryservicev1.CreateTLSCertificateRequest,
) (*registryservicev1.CreateTLSCertificateResponse, error) {
	// Parse TLS profile ID
	tlsProfileID, err := uuid.Parse(req.GetTlsProfileId())
	if err != nil {
		return nil, ErrInvalidTLSProfileID
	}

	// Create audit metadata
	auditmd := map[string]any{
		"tls_profile_id": tlsProfileID.String(),
	}

	// Create TLS certificate
	certificate, err := a.service.Create(
		ctx,
		tls_certificates.CreateData{
			TLSProfileID:        tlsProfileID,
			CertificateChainPEM: req.GetCertificateChainPem(),
			PrivateKeyPEM:       req.GetPrivateKeyPem(),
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

		return nil, fmt.Errorf("create TLS certificate: %w", err)
	}

	a.auditClient.Log(
		ctx,
		&auditclient.WriteData{
			Operation: nil,
			Actor:     nil,
			Metadata:  auditmd,
			Status:    auditclient.StatusSuccess,
			Result: map[string]any{
				"id": certificate.ID.String(),
			},
		},
	)

	return &registryservicev1.CreateTLSCertificateResponse{
		TlsCertificate: a.mapTLSCertificate(certificate),
	}, nil
}

// UpdateTLSCertificate updates a TLS certificate by ID.
func (a *Adapter) UpdateTLSCertificate(
	ctx context.Context,
	req *registryservicev1.UpdateTLSCertificateRequest,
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

	data := tls_certificates.UpdateData{}

	if req.GetData().CertificateChainPem != nil {
		certificateChainPEM := req.GetData().GetCertificateChainPem()

		data.CertificateChainPEM = &certificateChainPEM
	}

	if req.GetData().PrivateKeyPem != nil {
		privateKeyPEM := req.GetData().GetPrivateKeyPem()

		data.PrivateKeyPEM = &privateKeyPEM
	}

	// Update TLS certificate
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

		return nil, fmt.Errorf("update TLS certificate: %w", err)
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

// SearchTLSCertificate returns TLS certificates matching the provided filters.
func (a *Adapter) SearchTLSCertificate(
	ctx context.Context,
	req *registryservicev1.SearchTLSCertificateRequest,
) (*registryservicev1.SearchTLSCertificateResponse, error) {
	// Parse IDs
	data := tls_certificates.SearchData{
		ID:           make([]uuid.UUID, 0, len(req.GetId())),
		TLSProfileID: make([]uuid.UUID, 0, len(req.GetTlsProfileId())),
	}

	for _, value := range req.GetId() {
		id, err := uuid.Parse(value)
		if err != nil {
			return nil, ErrInvalidID
		}

		data.ID = append(data.ID, id)
	}

	for _, value := range req.GetTlsProfileId() {
		tlsProfileID, err := uuid.Parse(value)
		if err != nil {
			return nil, ErrInvalidTLSProfileID
		}

		data.TLSProfileID = append(data.TLSProfileID, tlsProfileID)
	}

	// Search TLS certificates
	certificates, err := a.service.Search(ctx, data)
	if err != nil {
		return nil, fmt.Errorf("search TLS certificates: %w", err)
	}

	// Make response
	response := &registryservicev1.SearchTLSCertificateResponse{
		TlsCertificates: make([]*registryservicev1.TLSCertificate, 0, len(certificates)),
	}

	for i := range certificates {
		response.TlsCertificates = append(
			response.TlsCertificates,
			a.mapTLSCertificate(&certificates[i]),
		)
	}

	return response, nil
}

// DeleteTLSCertificate deletes a TLS certificate by ID.
func (a *Adapter) DeleteTLSCertificate(
	ctx context.Context,
	req *registryservicev1.DeleteTLSCertificateRequest,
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

	// Delete TLS certificate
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

		return nil, fmt.Errorf("delete TLS certificate: %w", err)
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

func (a *Adapter) mapTLSCertificate(
	certificate *domain.TLSCertificate,
) *registryservicev1.TLSCertificate {
	return &registryservicev1.TLSCertificate{
		Id:                  certificate.ID.String(),
		TlsProfile:          a.mapTLSProfile(&certificate.TLSProfile),
		CertificateChainPem: certificate.CertificateChainPEM,
		PrivateKeyPem:       certificate.PrivateKeyPEM,
		ServerNames:         certificate.ServerNames,
		Created:             timestamppb.New(certificate.Created),
		Updated:             timestamppb.New(certificate.Updated),
	}
}

func (a *Adapter) mapTLSProfile(
	profile *domain.TLSProfile,
) *registryservicev1.TLSProfile {
	return &registryservicev1.TLSProfile{
		Id:       profile.ID.String(),
		Listener: a.mapListener(&profile.Listener),
		Address:  profile.Address,
		Port:     profile.Port,
		Created:  timestamppb.New(profile.Created),
		Updated:  timestamppb.New(profile.Updated),
	}
}

func (a *Adapter) mapListener(
	listener *domain.Listener,
) *registryservicev1.Listener {
	return &registryservicev1.Listener{
		Id:      listener.ID.String(),
		Type:    a.mapListenerType(listener.Type),
		Address: listener.Address,
		Port:    listener.Port,
		System:  listener.System,
		Created: timestamppb.New(listener.Created),
		Updated: timestamppb.New(listener.Updated),
	}
}

func (a *Adapter) mapListenerType(
	listenerType domain.ListenerType,
) registryservicev1.ListenerType {
	switch listenerType {
	case domain.ListenerTypeHTTP:
		return registryservicev1.ListenerType_LISTENER_TYPE_HTTP
	case domain.ListenerTypeGRPC:
		return registryservicev1.ListenerType_LISTENER_TYPE_GRPC
	default:
		return registryservicev1.ListenerType_LISTENER_TYPE_UNSPECIFIED
	}
}
