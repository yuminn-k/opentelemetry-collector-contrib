// Copyright The OpenTelemetry Authors
// SPDX-License-Identifier: Apache-2.0

package mongodbatlasreceiver

import (
	"context"
	"testing"

	"github.com/stretchr/testify/require"
	"go.opentelemetry.io/collector/component"
	"go.opentelemetry.io/collector/extension/xextension/storage"

	"github.com/open-telemetry/opentelemetry-collector-contrib/receiver/mongodbatlasreceiver/internal/metadata"
)

type closeTrackingClient struct {
	storage.Client
	closed bool
}

func (c *closeTrackingClient) Close(context.Context) error {
	c.closed = true
	return nil
}

type closeTrackingStorage struct {
	clients []*closeTrackingClient
}

func (*closeTrackingStorage) Start(context.Context, component.Host) error { return nil }

func (*closeTrackingStorage) Shutdown(context.Context) error { return nil }

func (s *closeTrackingStorage) GetClient(context.Context, component.Kind, component.ID, string) (storage.Client, error) {
	c := &closeTrackingClient{Client: storage.NewNopClient()}
	s.clients = append(s.clients, c)
	return c, nil
}

type storageHost struct {
	extensions map[component.ID]component.Component
}

func (h storageHost) GetExtensions() map[component.ID]component.Component { return h.extensions }

func TestCombinedLogsReceiverClosesStorageClient(t *testing.T) {
	storageID := component.MustNewID("test_storage")
	ext := &closeTrackingStorage{}
	host := storageHost{extensions: map[component.ID]component.Component{storageID: ext}}

	recv := &combinedLogsReceiver{
		id:        component.NewID(metadata.Type),
		storageID: &storageID,
	}
	require.NoError(t, recv.Start(t.Context(), host))
	require.NoError(t, recv.Shutdown(t.Context()))

	require.Len(t, ext.clients, 1)
	require.True(t, ext.clients[0].closed, "storage client should be closed on shutdown")
}
