// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

// Package identity is the ERI Identity service the provider's endpoints
// serve.
package identity

import (
	"context"
	"crypto/rand"
	"maps"
	"slices"

	identityv1alpha1 "github.com/ectobase/ectobase/eri/gen/ectobase/eri/identity/v1alpha1"

	"github.com/ectobase/ectobase-provider-evpn/internal/version"
)

// ContractVersion is the ERI contract version the provider implements.
const ContractVersion = "v1alpha1"

// instanceID names this process: random at every start, and the same on
// every endpoint it serves, so core tells a restart from a reconnect.
var instanceID = rand.Text()

// Server is an Identity server.
type Server struct {
	identityv1alpha1.UnimplementedIdentityServer

	// Services are the fully-qualified ERI services of the endpoint.
	Services []string
	// Capabilities are reported by GetInfo.
	Capabilities map[string]string
	// Ready, when set, decides Probe: an error means not ready.
	Ready func(ctx context.Context) error
}

func (s *Server) GetInfo(context.Context, *identityv1alpha1.GetInfoRequest) (*identityv1alpha1.GetInfoResponse, error) {
	return &identityv1alpha1.GetInfoResponse{
		Provider:        version.Provider,
		Version:         version.Version,
		Services:        slices.Clone(s.Services),
		Capabilities:    maps.Clone(s.Capabilities),
		ContractVersion: ContractVersion,
		InstanceId:      instanceID,
	}, nil
}

func (s *Server) Probe(ctx context.Context, _ *identityv1alpha1.ProbeRequest) (*identityv1alpha1.ProbeResponse, error) {
	return &identityv1alpha1.ProbeResponse{Ready: s.Ready == nil || s.Ready(ctx) == nil, InstanceId: instanceID}, nil
}
