// Copyright 2017 LinkedIn Corp. Licensed under the Apache License, Version
// 2.0 (the "License"); you may not use this file except in compliance with
// the License. You may obtain a copy of the License at
// http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.

package consumer

import (
	"testing"
	"time"

	"github.com/IBM/sarama"
	"github.com/spf13/viper"
	"github.com/stretchr/testify/assert"

	"github.com/linkedin/Burrow/core/internal/helpers"
	"github.com/linkedin/Burrow/core/protocol"
)

// A backfill partition consumer counts as finished once it has read up to its end offset.
func TestKafkaClient_waitForBackfill(t *testing.T) {
	module := fixtureModule()
	module.Configure("test", "consumer.test-backfill")
	assert.True(t, module.backfilling(), "Expected a backfill-earliest module to report backfilling")

	messageChan := make(chan *sarama.ConsumerMessage)
	errorChan := make(chan *sarama.ConsumerError)
	consumer := &helpers.MockSaramaPartitionConsumer{}
	consumer.On("AsyncClose").Return()
	consumer.On("Messages").Return(func() <-chan *sarama.ConsumerMessage { return messageChan }())
	consumer.On("Errors").Return(func() <-chan *sarama.ConsumerError { return errorChan }())

	// Drain the offsets the consumer reports for its own progress
	go func() {
		for range module.App.StorageChannel {
		}
	}()

	module.running.Add(1)
	module.backfillRunning.Add(1)
	go module.partitionConsumer(consumer, &backfillEndOffset{Value: 10})

	// Still replaying: not finished
	messageChan <- &sarama.ConsumerMessage{Topic: "__consumer_offsets", Partition: 0, Offset: 5}
	assert.False(t, module.waitForBackfill(50*time.Millisecond), "Expected backfill to still be running")

	// Reached the end offset: finished
	messageChan <- &sarama.ConsumerMessage{Topic: "__consumer_offsets", Partition: 0, Offset: 10}
	assert.True(t, module.waitForBackfill(time.Second), "Expected backfill to be finished")

	close(module.quitChannel)
	module.running.Wait()
}

func TestKafkaClient_backfilling_Disabled(t *testing.T) {
	module := fixtureModule()
	module.Configure("test", "consumer.test")
	assert.False(t, module.backfilling(), "Expected a module without backfill-earliest not to report backfilling")
	assert.True(t, module.waitForBackfill(time.Millisecond), "Expected waitForBackfill to return at once")
}

// fakeBackfillModule is a consumer module whose backfill finishes when release is closed
type fakeBackfillModule struct {
	helpers.MockModule
	release chan struct{}
}

func (m *fakeBackfillModule) backfilling() bool { return true }
func (m *fakeBackfillModule) waitForBackfill(timeout time.Duration) bool {
	if timeout <= 0 {
		<-m.release
		return true
	}
	select {
	case <-m.release:
		return true
	case <-time.After(timeout):
		return false
	}
}

func waitForReady(coordinator *Coordinator, within time.Duration) bool {
	deadline := time.Now().Add(within)
	for time.Now().Before(deadline) {
		if coordinator.App.IsAppReady() {
			return true
		}
		time.Sleep(5 * time.Millisecond)
	}
	return coordinator.App.IsAppReady()
}

// Burrow must not report ready while a backfill is still replaying old offsets (#874)
func TestCoordinator_Start_ReadyAfterBackfill(t *testing.T) {
	coordinator := fixtureCoordinator()
	coordinator.Configure()
	viper.Set("general.backfill-ready-timeout", 0)

	module := &fakeBackfillModule{release: make(chan struct{})}
	module.On("Start").Return(nil)
	module.On("Stop").Return(nil)
	coordinator.modules = map[string]protocol.Module{"test": module}

	assert.Nil(t, coordinator.Start(), "Expected Start to return no error")
	assert.False(t, waitForReady(coordinator, 100*time.Millisecond), "Expected not ready while backfill runs")

	close(module.release)
	assert.True(t, waitForReady(coordinator, time.Second), "Expected ready once backfill finished")
	coordinator.Stop()
}

// A backfill that never finishes (for example, the last offset is a transaction marker the consumer never sees)
// must not keep Burrow unready forever.
func TestCoordinator_Start_ReadyAfterBackfillTimeout(t *testing.T) {
	coordinator := fixtureCoordinator()
	coordinator.Configure()
	viper.Set("general.backfill-ready-timeout", 1)

	module := &fakeBackfillModule{release: make(chan struct{})}
	module.On("Start").Return(nil)
	module.On("Stop").Return(nil)
	coordinator.modules = map[string]protocol.Module{"test": module}

	assert.Nil(t, coordinator.Start(), "Expected Start to return no error")
	assert.False(t, coordinator.App.IsAppReady(), "Expected not ready right after Start")
	assert.True(t, waitForReady(coordinator, 3*time.Second), "Expected ready after the timeout")
	close(module.release)
	coordinator.Stop()
}

func TestCoordinator_Start_ReadyWithoutBackfill(t *testing.T) {
	coordinator := fixtureCoordinator()
	coordinator.Configure()

	module := &helpers.MockModule{}
	module.On("Start").Return(nil)
	module.On("Stop").Return(nil)
	coordinator.modules = map[string]protocol.Module{"test": module}

	assert.Nil(t, coordinator.Start(), "Expected Start to return no error")
	assert.True(t, coordinator.App.IsAppReady(), "Expected ready as soon as Start returns")
	coordinator.Stop()
}
