// Copyright 2026 NVIDIA CORPORATION
// SPDX-License-Identifier: Apache-2.0

package reclaim_test

import (
	"testing"

	"github.com/stretchr/testify/require"
	"go.uber.org/mock/gomock"

	"github.com/kai-scheduler/KAI-scheduler/pkg/scheduler/actions/allocate"
	"github.com/kai-scheduler/KAI-scheduler/pkg/scheduler/actions/reclaim"
	"github.com/kai-scheduler/KAI-scheduler/pkg/scheduler/api/common_info"
	"github.com/kai-scheduler/KAI-scheduler/pkg/scheduler/api/pod_status"
	"github.com/kai-scheduler/KAI-scheduler/pkg/scheduler/constants"
	"github.com/kai-scheduler/KAI-scheduler/pkg/scheduler/test_utils"
	"github.com/kai-scheduler/KAI-scheduler/pkg/scheduler/test_utils/jobs_fake"
	"github.com/kai-scheduler/KAI-scheduler/pkg/scheduler/test_utils/nodes_fake"
	"github.com/kai-scheduler/KAI-scheduler/pkg/scheduler/test_utils/tasks_fake"
)

func TestIssue2828AlreadyPendingCompetitor(t *testing.T) {
	test_utils.InitTestingInfrastructure()

	for _, tc := range []struct {
		name            string
		nodes           map[string]nodes_fake.TestNodeBasic
		queues          []test_utils.TestQueueBasic
		competitorQueue string
		victimQueue     string
		reclaimerGPUs   float64
		competitorGPUs  float64
		victimGPUs      float64
	}{
		{
			name:  "same queue, larger competitor over fair share",
			nodes: map[string]nodes_fake.TestNodeBasic{"node0": {GPUs: 2}},
			queues: []test_utils.TestQueueBasic{
				{Name: "a", DeservedGPUs: 1, GPUOverQuotaWeight: 1},
				{Name: "b", DeservedGPUs: 1, GPUOverQuotaWeight: 1},
			},
			competitorQueue: "a", victimQueue: "b",
			reclaimerGPUs: 1, competitorGPUs: 2, victimGPUs: 2,
		},
		{
			name:  "victim queue, smaller competitor",
			nodes: map[string]nodes_fake.TestNodeBasic{"node0": {GPUs: 2}, "node1": {GPUs: 1}},
			queues: []test_utils.TestQueueBasic{
				{Name: "a", DeservedGPUs: 2, GPUOverQuotaWeight: 1},
				{Name: "b", DeservedGPUs: 1, GPUOverQuotaWeight: 1},
			},
			competitorQueue: "b", victimQueue: "b",
			reclaimerGPUs: 2, competitorGPUs: 1, victimGPUs: 2,
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctrl := gomock.NewController(t)
			reclaimer := &jobs_fake.TestJobBasic{
				Name: "reclaimer", Namespace: "default", QueueName: "a",
				RequiredGPUsPerTask: tc.reclaimerGPUs, Priority: constants.PriorityTrainNumber,
				Tasks: []*tasks_fake.TestTaskBasic{{State: pod_status.Pending, NodeAffinityNames: []string{"node0"}}},
			}
			competitor := &jobs_fake.TestJobBasic{
				Name: "competitor", Namespace: "default", QueueName: tc.competitorQueue,
				RequiredGPUsPerTask: tc.competitorGPUs, Priority: constants.PriorityTrainNumber,
				JobAgeInMinutes: 10,
				Tasks:           []*tasks_fake.TestTaskBasic{{State: pod_status.Pending, NodeAffinityNames: []string{"node0"}}},
			}
			victim := &jobs_fake.TestJobBasic{
				Name: "victim", Namespace: "default", QueueName: tc.victimQueue,
				RequiredGPUsPerTask: tc.victimGPUs, Priority: constants.PriorityTrainNumber,
				Tasks: []*tasks_fake.TestTaskBasic{{State: pod_status.Running, NodeName: "node0"}},
			}
			topology := test_utils.TestTopologyBasic{
				Jobs:  []*jobs_fake.TestJobBasic{reclaimer, competitor, victim},
				Nodes: tc.nodes, Queues: tc.queues,
				Mocks: &test_utils.TestMock{CacheRequirements: &test_utils.CacheMocking{
					NumberOfCacheBinds: 1, NumberOfCacheEvictions: 1, NumberOfPipelineActions: 1,
				}},
			}

			first := test_utils.BuildSession(topology, ctrl)
			reclaimerID := common_info.NewPodGroupID("default", "reclaimer")
			competitorID := common_info.NewPodGroupID("default", "competitor")
			victimID := common_info.NewPodGroupID("default", "victim")
			allocate.New().Execute(first)
			require.Equal(t, 1, first.ClusterInfo.PodGroupInfos[reclaimerID].GetNumPendingTasks())
			require.Equal(t, 1, first.ClusterInfo.PodGroupInfos[competitorID].GetNumPendingTasks())
			if tc.competitorQueue != reclaimer.QueueName {
				require.True(t, first.QueueOrderFn(first.ClusterInfo.Queues["a"], first.ClusterInfo.Queues["b"],
					first.ClusterInfo.PodGroupInfos[reclaimerID], first.ClusterInfo.PodGroupInfos[competitorID], nil, nil))
			}
			reclaim.New().Execute(first)
			require.Len(t, first.ClusterInfo.PodGroupInfos[reclaimerID].PodStatusIndex[pod_status.Pipelined], 1)
			require.Len(t, first.ClusterInfo.PodGroupInfos[victimID].PodStatusIndex[pod_status.Releasing], 1)
			require.Equal(t, 1, first.ClusterInfo.PodGroupInfos[competitorID].GetNumPendingTasks())

			// Model informer state after the bare victim pod and its PodGroup are gone.
			topology.Jobs = []*jobs_fake.TestJobBasic{reclaimer, competitor}
			second := test_utils.BuildSession(topology, ctrl)
			require.Equal(t, 1, second.ClusterInfo.PodGroupInfos[reclaimerID].GetNumPendingTasks())
			if tc.competitorQueue != reclaimer.QueueName {
				require.True(t, second.QueueOrderFn(second.ClusterInfo.Queues["b"], second.ClusterInfo.Queues["a"],
					second.ClusterInfo.PodGroupInfos[competitorID], second.ClusterInfo.PodGroupInfos[reclaimerID], nil, nil))
			}
			allocate.New().Execute(second)
			require.Equal(t, 1, second.ClusterInfo.PodGroupInfos[reclaimerID].GetNumPendingTasks())
			binding := second.ClusterInfo.PodGroupInfos[competitorID].PodStatusIndex[pod_status.Binding]
			require.Len(t, binding, 1)
			for _, task := range binding {
				require.Equal(t, "node0", task.NodeName)
			}
		})
	}
}
