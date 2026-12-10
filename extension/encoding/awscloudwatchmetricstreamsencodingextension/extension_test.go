// Copyright The OpenTelemetry Authors
// SPDX-License-Identifier: Apache-2.0

package awscloudwatchmetricstreamsencodingextension

import (
	"encoding/binary"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.opentelemetry.io/collector/extension/extensiontest"
	"go.opentelemetry.io/collector/pdata/pmetric"
	"go.opentelemetry.io/collector/pdata/pmetric/pmetricotlp"
)

func TestNew_JSON(t *testing.T) {
	e, err := newExtension(&Config{Format: formatJSON}, extensiontest.NewNopSettings(extensiontest.NopType))
	require.NoError(t, err)
	require.NotNil(t, e)

	_, err = e.UnmarshalMetrics([]byte("a"))
	assert.ErrorContains(t, err, "failed to unmarshal metrics as 'json' format")
}

func TestNew_OpenTelemetry10(t *testing.T) {
	e, err := newExtension(&Config{Format: formatOpenTelemetry10}, extensiontest.NewNopSettings(extensiontest.NopType))
	require.NoError(t, err)
	require.NotNil(t, e)

	_, err = e.UnmarshalMetrics([]byte("a"))
	assert.ErrorContains(t, err, "failed to unmarshal metrics as 'opentelemetry1.0' format")
}

func TestNew_OpenTelemetry10SetsScopeVersion(t *testing.T) {
	settings := extensiontest.NewNopSettings(extensiontest.NopType)
	settings.BuildInfo.Version = "1.2.3"
	e, err := newExtension(&Config{Format: formatOpenTelemetry10}, settings)
	require.NoError(t, err)

	md := pmetric.NewMetrics()
	md.ResourceMetrics().AppendEmpty().ScopeMetrics().AppendEmpty().Metrics().AppendEmpty().SetName("test")
	msg, err := pmetricotlp.NewExportRequestFromMetrics(md).MarshalProto()
	require.NoError(t, err)
	record := binary.AppendUvarint(nil, uint64(len(msg)))
	record = append(record, msg...)

	got, err := e.UnmarshalMetrics(record)
	require.NoError(t, err)
	require.Equal(t, 1, got.ResourceMetrics().Len())
	assert.Equal(t, "1.2.3", got.ResourceMetrics().At(0).ScopeMetrics().At(0).Scope().Version())
}

func TestNew_Unimplemented(t *testing.T) {
	e, err := newExtension(&Config{Format: "invalid"}, extensiontest.NewNopSettings(extensiontest.NopType))
	require.Error(t, err)
	require.Nil(t, e)
	assert.EqualError(t, err, `unimplemented format "invalid"`)
}
