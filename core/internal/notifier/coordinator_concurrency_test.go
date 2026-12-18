// Copyright 2017 LinkedIn Corp. Licensed under the Apache License, Version
// 2.0 (the "License"); you may not use this file except in compliance with
// the License. You may obtain a copy of the License at
// http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.

package notifier

import (
	"regexp"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/spf13/viper"
	"github.com/stretchr/testify/assert"

	"github.com/linkedin/Burrow/core/internal/helpers"
	"github.com/linkedin/Burrow/core/protocol"
)

// countingModule is a notifier Module that accepts every group and counts Notify calls. It is safe to use from
// several goroutines at once, unlike the testify mock.
type countingModule struct {
	helpers.MockModule
	opens  int32
	closes int32
}

func (m *countingModule) GetName() string                                        { return "test" }
func (m *countingModule) GetGroupAllowlist() *regexp.Regexp                      { return nil }
func (m *countingModule) GetGroupDenylist() *regexp.Regexp                       { return nil }
func (m *countingModule) AcceptConsumerGroup(*protocol.ConsumerGroupStatus) bool { return true }
func (m *countingModule) Notify(_ *protocol.ConsumerGroupStatus, _ string, _ time.Time, isClose bool) {
	if isClose {
		atomic.AddInt32(&m.closes, 1)
	} else {
		atomic.AddInt32(&m.opens, 1)
	}
}

// Responses for the same group are handled by concurrent goroutines (see responseLoop). They mutate the group's
// ID, Start and LastNotify fields, so they must not run unsynchronized. Run with -race: before the fix this reports
// a data race on LastNotify, and without the race detector it can crash with "concurrent map writes".
func TestCoordinator_checkAndSendResponseToModules_ConcurrentSameGroup(t *testing.T) {
	coordinator := fixtureCoordinator()
	coordinator.modules = make(map[string]protocol.Module)
	coordinator.clusters = make(map[string]*clusterGroups)
	coordinator.notifyModuleFunc = coordinator.notifyModule
	coordinator.clusterLock = &sync.RWMutex{}

	module := &countingModule{}
	coordinator.modules["test"] = module

	coordinator.clusters["testcluster"] = &clusterGroups{
		Lock:   &sync.RWMutex{},
		Groups: make(map[string]*consumerGroup),
	}
	group := &consumerGroup{LastNotify: make(map[string]time.Time)}
	coordinator.clusters["testcluster"].Groups["testgroup"] = group

	viper.Reset()
	viper.Set("notifier.test.threshold", 1)
	viper.Set("notifier.test.send-once", true)
	defer viper.Reset()

	const workers = 50
	start := make(chan struct{})
	var wg sync.WaitGroup
	for i := 0; i < workers; i++ {
		wg.Add(1)
		coordinator.running.Add(1)
		go func() {
			defer wg.Done()
			<-start
			coordinator.checkAndSendResponseToModules(&protocol.ConsumerGroupStatus{
				Cluster: "testcluster",
				Group:   "testgroup",
				Status:  protocol.StatusWarning,
			})
		}()
	}
	close(start)
	wg.Wait()

	// All responses belong to one incident: one ID, and send-once means exactly one open notification.
	assert.NotEqual(t, "", group.ID, "Expected the incident to have an ID")
	assert.False(t, group.Start.IsZero(), "Expected the incident to have a start time")
	assert.Equal(t, int32(1), atomic.LoadInt32(&module.opens), "Expected exactly one open notification with send-once")
	assert.Equal(t, int32(0), atomic.LoadInt32(&module.closes), "Expected no close notifications")
}
