package collector

import (
	"testing"

	"github.com/stretchr/testify/assert"
	podResourcesAPI "k8s.io/kubelet/pkg/apis/podresources/v1"
)

func claimResource(driverName string, deviceName string) *podResourcesAPI.ClaimResource {
	return &podResourcesAPI.ClaimResource{
		DriverName: driverName,
		PoolName:   "node",
		DeviceName: deviceName,
	}
}

func fakePodResources() *podResourcesAPI.ListPodResourcesResponse {
	return &podResourcesAPI.ListPodResourcesResponse{
		PodResources: []*podResourcesAPI.PodResources{
			{
				Name:      "device-plugin-pod",
				Namespace: "ns-a",
				Containers: []*podResourcesAPI.ContainerResources{
					{
						Name: "main",
						Devices: []*podResourcesAPI.ContainerDevices{
							{ResourceName: "furiosa.ai/rngd", DeviceIds: []string{"uuid-0"}},
							{ResourceName: "example.com/gpu", DeviceIds: []string{"gpu-0"}},
						},
					},
				},
			},
			{
				Name:      "dra-pod",
				Namespace: "ns-b",
				Containers: []*podResourcesAPI.ContainerResources{
					{
						Name: "main",
						DynamicResources: []*podResourcesAPI.DynamicResource{
							{
								ClaimName:      "npu-claim",
								ClaimNamespace: "ns-b",
								ClaimResources: []*podResourcesAPI.ClaimResource{
									claimResource(furiosaDRADriverName, "npu1"),
									claimResource(furiosaDRADriverName, "npu2"),
								},
							},
							{
								ClaimName:      "gpu-claim",
								ClaimNamespace: "ns-b",
								ClaimResources: []*podResourcesAPI.ClaimResource{
									claimResource("gpu.example.com", "npu3"),
								},
							},
						},
					},
					{Name: "sidecar"},
				},
			},
		},
	}
}

func TestBuildMultiWiseCacheFrom(t *testing.T) {
	deviceWise, coreWise := buildMultiWiseCacheFrom(fakePodResources())

	expected := map[string]podInfo{
		"uuid-0": {Name: "device-plugin-pod", Namespace: "ns-a", ContainerName: "main", AllocatedPE: getAllocatedPE(), CoreLabel: "0-7"},
		"npu1":   {Name: "dra-pod", Namespace: "ns-b", ContainerName: "main", AllocatedPE: getAllocatedPE(), CoreLabel: "0-7"},
		"npu2":   {Name: "dra-pod", Namespace: "ns-b", ContainerName: "main", AllocatedPE: getAllocatedPE(), CoreLabel: "0-7"},
	}

	assert.Len(t, deviceWise, len(expected))
	assert.Len(t, coreWise, len(expected))

	for key, info := range expected {
		assert.Equal(t, []podInfo{info}, deviceWise[key], key)
		assert.Len(t, coreWise[key], len(getAllocatedPE()), key)
		assert.Equal(t, info, coreWise[key][7], key)
	}
}

func TestKubeResourcesMapper_TransformDeviceMetrics(t *testing.T) {
	deviceWise, coreWise := buildMultiWiseCacheFrom(fakePodResources())
	mapper := &kubeResourcesMapper{enabled: true, deviceWiseCache: deviceWise, coreWiseCache: coreWise}

	newDeviceMetric := func(deviceName string, deviceUUID string) Metric {
		metric := newMetric()
		metric[device] = deviceName
		metric[uuid] = deviceUUID
		metric[core] = "3"
		return metric
	}

	tests := []struct {
		description string
		metric      Metric
		expectedPod string
	}{
		{
			description: "device allocated by the device plugin is matched by uuid",
			metric:      newDeviceMetric("npu0", "uuid-0"),
			expectedPod: "device-plugin-pod",
		},
		{
			description: "device allocated by the DRA driver is matched by device name",
			metric:      newDeviceMetric("npu1", "uuid-1"),
			expectedPod: "dra-pod",
		},
		{
			description: "every device of a claim is matched",
			metric:      newDeviceMetric("npu2", "uuid-2"),
			expectedPod: "dra-pod",
		},
		{
			description: "device allocated by another DRA driver is not matched",
			metric:      newDeviceMetric("npu3", "uuid-3"),
			expectedPod: "",
		},
	}

	for _, tc := range tests {
		for _, coreWiseMetric := range []bool{false, true} {
			t.Run(tc.description, func(t *testing.T) {
				transformed := mapper.TransformDeviceMetrics(MetricContainer{tc.metric}, coreWiseMetric)

				assert.Len(t, transformed, 1)
				assert.Equal(t, tc.expectedPod, transformed[0][kubernetesPod])
				assert.Equal(t, tc.metric[uuid], transformed[0][uuid])

				if tc.expectedPod != "" {
					assert.Equal(t, "main", transformed[0][kubernetesContainer])
				}
			})
		}
	}
}
