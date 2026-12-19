// Copyright The OpenTelemetry Authors
// SPDX-License-Identifier: Apache-2.0

package clusterresourcequota

import (
	"path/filepath"
	"testing"
	"time"

	quotav1 "github.com/openshift/api/quota/v1"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.opentelemetry.io/collector/pdata/pcommon"
	"go.opentelemetry.io/collector/receiver/receivertest"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	"github.com/open-telemetry/opentelemetry-collector-contrib/pkg/golden"
	"github.com/open-telemetry/opentelemetry-collector-contrib/pkg/pdatatest/pmetrictest"
	"github.com/open-telemetry/opentelemetry-collector-contrib/receiver/k8sclusterreceiver/internal/metadata"
	"github.com/open-telemetry/opentelemetry-collector-contrib/receiver/k8sclusterreceiver/internal/testutils"
)

func TestClusterRequestQuotaMetrics(t *testing.T) {
	crq := testutils.NewClusterResourceQuota("1")

	ts := pcommon.Timestamp(time.Now().UnixNano())
	mb := metadata.NewMetricsBuilder(metadata.NewDefaultMetricsBuilderConfig(), receivertest.NewNopSettings(metadata.Type))
	RecordMetrics(mb, crq, ts)
	m := mb.Emit()

	expected, err := golden.ReadMetrics(filepath.Join("testdata", "expected.yaml"))
	require.NoError(t, err)
	require.NoError(t, pmetrictest.CompareMetrics(expected, m,
		pmetrictest.IgnoreTimestamp(),
		pmetrictest.IgnoreStartTimestamp(),
		pmetrictest.IgnoreResourceMetricsOrder(),
		pmetrictest.IgnoreMetricsOrder(),
		pmetrictest.IgnoreScopeMetricsOrder(),
	),
	)
}

func TestClusterRequestQuotaMetricsCPUInMillicores(t *testing.T) {
	// "cpu" is the short form of "requests.cpu".
	crq := &quotav1.ClusterResourceQuota{
		ObjectMeta: metav1.ObjectMeta{Name: "test-clusterquota", UID: "test-clusterquota-uid"},
		Status: quotav1.ClusterResourceQuotaStatus{
			Total: corev1.ResourceQuotaStatus{
				Hard: corev1.ResourceList{corev1.ResourceCPU: resource.MustParse("2")},
				Used: corev1.ResourceList{corev1.ResourceCPU: resource.MustParse("500m")},
			},
			Namespaces: quotav1.ResourceQuotasStatusByNamespace{{
				Namespace: "ns1",
				Status: corev1.ResourceQuotaStatus{
					Hard: corev1.ResourceList{corev1.ResourceCPU: resource.MustParse("1")},
					Used: corev1.ResourceList{corev1.ResourceCPU: resource.MustParse("250m")},
				},
			}},
		},
	}
	mb := metadata.NewMetricsBuilder(metadata.NewDefaultMetricsBuilderConfig(), receivertest.NewNopSettings(metadata.Type))
	RecordMetrics(mb, crq, pcommon.Timestamp(time.Now().UnixNano()))
	ms := mb.Emit().ResourceMetrics().At(0).ScopeMetrics().At(0).Metrics()

	values := map[string]int64{}
	for i := 0; i < ms.Len(); i++ {
		values[ms.At(i).Name()] = ms.At(i).Gauge().DataPoints().At(0).IntValue()
	}
	assert.Equal(t, map[string]int64{
		"openshift.clusterquota.limit":        2000,
		"openshift.clusterquota.used":         500,
		"openshift.appliedclusterquota.limit": 1000,
		"openshift.appliedclusterquota.used":  250,
	}, values)
}
