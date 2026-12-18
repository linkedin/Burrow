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
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
)

// Two evaluation loops can overlap briefly after a ZooKeeper session bounce. Both read and write each group's
// last evaluation time while holding only read locks, so run with -race: this used to report a data race.
func TestCoordinator_sendDueEvaluatorRequests_Concurrent(t *testing.T) {
	coordinator := fixtureCoordinator()
	coordinator.Configure()

	coordinator.clusters["testcluster"] = &clusterGroups{
		Lock:   &sync.RWMutex{},
		Groups: make(map[string]*consumerGroup),
	}
	group := &consumerGroup{LastNotify: make(map[string]time.Time)}
	coordinator.clusters["testcluster"].Groups["testgroup"] = group

	// Drain the evaluation requests
	done := make(chan struct{})
	defer close(done)
	go func() {
		for {
			select {
			case <-coordinator.App.EvaluatorChannel:
			case <-done:
				return
			}
		}
	}()

	start := time.Now()
	var wg sync.WaitGroup
	for i := 0; i < 2; i++ {
		wg.Add(1)
		go func(offset int) {
			defer wg.Done()
			for j := 0; j < 200; j++ {
				// Each call is far enough in the future that the group is always due
				coordinator.sendDueEvaluatorRequests(start.Add(time.Duration(j*2+offset+1) * time.Hour))
			}
		}(i)
	}
	wg.Wait()

	assert.True(t, group.getLastEval().After(start), "Expected the group's last evaluation time to be updated")
}
