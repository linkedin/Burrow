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
	"bytes"
	"encoding/binary"
	"errors"
	"regexp"
	"sync"
	"time"

	"github.com/IBM/sarama"
	"github.com/spf13/viper"
	"go.uber.org/zap"

	"github.com/linkedin/Burrow/core/internal/helpers"
	"github.com/linkedin/Burrow/core/internal/httpserver"
	"github.com/linkedin/Burrow/core/protocol"
)

// KafkaClient is a consumer module which connects to a single Apache Kafka cluster and reads consumer group information
// from the offsets topic in the cluster, which is typically __consumer_offsets. The messages in this topic are decoded
// and the information is forwarded to the storage subsystem for use in evaluations.
type KafkaClient struct {
	// App is a pointer to the application context. This stores the channel to the storage subsystem
	App *protocol.ApplicationContext

	// Log is a logger that has been configured for this module to use. Normally, this means it has been set up with
	// fields that are appropriate to identify this coordinator
	Log *zap.Logger

	name                  string
	cluster               string
	servers               []string
	offsetsTopic          string
	startLatest           bool
	backfillEarliest      bool
	reportedConsumerGroup string
	saramaConfig          *sarama.Config
	groupAllowlist        *regexp.Regexp
	groupDenylist         *regexp.Regexp

	quitChannel chan struct{}
	running     sync.WaitGroup

	// backfillRunning counts the backfill partition consumers that have not yet reached their end offset
	backfillRunning sync.WaitGroup
}

type offsetKey struct {
	Group     string
	Topic     string
	Partition int32
	ErrorAt   string
}
type offsetValue struct {
	Offset    int64
	Timestamp int64
	ErrorAt   string
}
type metadataHeader struct {
	ProtocolType          string
	Generation            int32
	Protocol              string
	Leader                string
	CurrentStateTimestamp int64
}
type metadataMember struct {
	MemberID         string
	GroupInstanceID  string
	ClientID         string
	ClientHost       string
	RebalanceTimeout int32
	SessionTimeout   int32
	Assignment       map[string][]int32
}
type backfillEndOffset struct {
	Value int64
}

// Configure validates the configuration for the consumer. At minimum, there must be a cluster name to which these
// consumers belong, as well as a list of servers provided for the Kafka cluster, of the form host:port. If not
// explicitly configured, the offsets topic is set to the default for Kafka, which is __consumer_offsets. If the
// cluster name is unknown, or if the server list is missing or invalid, this func will panic.
func (module *KafkaClient) Configure(name, configRoot string) {
	module.Log.Info("configuring")

	module.name = name
	module.quitChannel = make(chan struct{})
	module.running = sync.WaitGroup{}
	module.backfillRunning = sync.WaitGroup{}

	module.cluster = viper.GetString(configRoot + ".cluster")
	if !viper.IsSet("cluster." + module.cluster) {
		panic("Consumer '" + name + "' references an unknown cluster '" + module.cluster + "'")
	}

	profile := viper.GetString(configRoot + ".client-profile")
	module.saramaConfig = helpers.GetSaramaConfigFromClientProfile(profile)

	module.servers = viper.GetStringSlice(configRoot + ".servers")
	if len(module.servers) == 0 {
		panic("No Kafka brokers specified for consumer " + module.name)
	} else if !helpers.ValidateHostList(module.servers) {
		panic("Consumer '" + name + "' has one or more improperly formatted servers (must be host:port)")
	}

	// Set defaults for configs if needed, and get them
	viper.SetDefault(configRoot+".offsets-topic", "__consumer_offsets")
	module.offsetsTopic = viper.GetString(configRoot + ".offsets-topic")
	module.startLatest = viper.GetBool(configRoot + ".start-latest")
	module.backfillEarliest = module.startLatest && viper.GetBool(configRoot+".backfill-earliest")
	module.reportedConsumerGroup = "burrow-" + module.name

	// Check for disallowed config values
	if viper.IsSet(configRoot+".group-whitelist") || viper.IsSet(configRoot+".group-blacklist") {
		module.Log.Panic("Please change configurations to allowlist and denylist")
		panic("Please change configurations to allowlist and denylist")
	}

	allowlist := viper.GetString(configRoot + ".group-allowlist")
	if allowlist != "" {
		re, err := regexp.Compile(allowlist)
		if err != nil {
			module.Log.Panic("Failed to compile group allowlist")
			panic(err)
		}
		module.groupAllowlist = re
	}

	denylist := viper.GetString(configRoot + ".group-denylist")
	if denylist != "" {
		re, err := regexp.Compile(denylist)
		if err != nil {
			module.Log.Panic("Failed to compile group denylist")
			panic(err)
		}
		module.groupDenylist = re
	}
}

// Start connects to the Kafka cluster using the Shopify/sarama client. Any error connecting to the cluster is returned
// to the caller. Once the client is set up, the consumers for the configured offsets topic are started.
func (module *KafkaClient) Start() error {
	module.Log.Info("starting")

	// Connect Kafka client
	client, err := sarama.NewClient(module.servers, module.saramaConfig)
	if err != nil {
		module.Log.Error("failed to start client", zap.Error(err))
		return err
	}

	// Start the consumers
	err = module.startKafkaConsumer(&helpers.BurrowSaramaClient{Client: client})
	if err != nil {
		module.Log.Error("failed to start consumer", zap.Error(err))
		client.Close()
		return err
	}

	return nil
}

// Stop closes the goroutines that listen to the client consumer.
func (module *KafkaClient) Stop() error {
	module.Log.Info("stopping")

	close(module.quitChannel)
	module.running.Wait()

	return nil
}

func (module *KafkaClient) startBackfillPartitionConsumer(partition int32, client helpers.SaramaClient, consumer sarama.Consumer) error {
	pconsumer, err := consumer.ConsumePartition(module.offsetsTopic, partition, sarama.OffsetOldest)
	if err != nil {
		module.Log.Error("failed to consume partition",
			zap.String("topic", module.offsetsTopic),
			zap.Int32("partition", partition),
			zap.String("error", err.Error()),
		)
		return err
	}

	// We check for an empty partition after building the consumer, otherwise we
	// could be unlucky enough to observe a nonempty partition
	// whose only segment expires right after we check.
	oldestOffset, err := client.GetOffset(module.offsetsTopic, partition, sarama.OffsetOldest)
	if err != nil {
		module.Log.Error("failed to get oldest offset",
			zap.String("topic", module.offsetsTopic),
			zap.Int32("partition", partition),
			zap.String("error", err.Error()),
		)
		return err
	}

	newestOffset, err := client.GetOffset(module.offsetsTopic, partition, sarama.OffsetNewest)
	if err != nil {
		module.Log.Error("failed to get newest offset",
			zap.String("topic", module.offsetsTopic),
			zap.Int32("partition", partition),
			zap.String("error", err.Error()),
		)
		return err
	}
	if newestOffset > 0 {
		// GetOffset returns the next (not yet published) offset, but we want the latest published offset.
		newestOffset--
	}

	if oldestOffset >= newestOffset {
		module.Log.Info("not backfilling empty partition",
			zap.String("topic", module.offsetsTopic),
			zap.Int32("partition", partition),
			zap.Int64("oldestOffset", oldestOffset),
			zap.Int64("newestOffset", newestOffset),
		)
		pconsumer.AsyncClose()
	} else {
		module.running.Add(1)
		module.backfillRunning.Add(1)
		endWaterMark := &backfillEndOffset{newestOffset}
		module.Log.Debug("consuming backfill",
			zap.Int32("partition", partition),
			zap.Int64("oldestOffset", oldestOffset),
			zap.Int64("newestOffset", newestOffset),
		)
		go module.partitionConsumer(pconsumer, endWaterMark)
	}
	return nil
}

func (module *KafkaClient) partitionConsumer(consumer sarama.PartitionConsumer, stopAtOffset *backfillEndOffset) {
	defer module.running.Done()
	if stopAtOffset != nil {
		defer module.backfillRunning.Done()
	}
	defer consumer.AsyncClose()

	for {
		select {
		case msg := <-consumer.Messages():
			if msg == nil {
				continue
			}
			if module.reportedConsumerGroup != "" {
				burrowOffset := &protocol.StorageRequest{
					RequestType: protocol.StorageSetConsumerOffset,
					Cluster:     module.cluster,
					Topic:       msg.Topic,
					Partition:   msg.Partition,
					Group:       module.reportedConsumerGroup,
					Timestamp:   time.Now().Unix() * 1000,
					Offset:      msg.Offset + 1, // emulating a consumer which should commit (lastSeenOffset+1)
					Order:       msg.Offset,
				}
				helpers.TimeoutSendStorageRequest(module.App.StorageChannel, burrowOffset, 1)
			}

			module.processConsumerOffsetsMessage(msg)

			if stopAtOffset != nil && msg.Offset >= stopAtOffset.Value {
				module.Log.Debug("backfill consumer reached target offset, terminating",
					zap.Int32("partition", msg.Partition),
					zap.Int64("offset", stopAtOffset.Value),
				)
				return
			}
		case err := <-consumer.Errors():
			if err == nil {
				continue
			}
			module.Log.Error("consume error",
				zap.String("topic", err.Topic),
				zap.Int32("partition", err.Partition),
				zap.String("error", err.Err.Error()),
			)
		case <-module.quitChannel:
			return
		}
	}
}

// backfilling returns true if this module backfills offsets from the start of the offsets topic
func (module *KafkaClient) backfilling() bool {
	return module.backfillEarliest
}

// waitForBackfill blocks until every backfill partition consumer has reached its end offset (or stopped), or until
// timeout passes. A timeout of zero or less waits without a limit. It returns false if the timeout passed first.
func (module *KafkaClient) waitForBackfill(timeout time.Duration) bool {
	done := make(chan struct{})
	go func() {
		module.backfillRunning.Wait()
		close(done)
	}()

	if timeout <= 0 {
		<-done
		return true
	}
	select {
	case <-done:
		return true
	case <-time.After(timeout):
		return false
	}
}

func (module *KafkaClient) startKafkaConsumer(client helpers.SaramaClient) error {
	// Create the consumer from the client
	consumer, err := client.NewConsumerFromClient()
	if err != nil {
		module.Log.Error("failed to get new consumer", zap.Error(err))
		client.Close()
		return err
	}

	// Get a partition count for the consumption topic
	partitions, err := client.Partitions(module.offsetsTopic)
	if err != nil {
		module.Log.Error("failed to get partition count",
			zap.String("topic", module.offsetsTopic),
			zap.String("error", err.Error()),
		)
		client.Close()
		return err
	}

	// Default to bootstrapping the offsets topic, unless configured otherwise
	startFrom := sarama.OffsetOldest
	if module.startLatest {
		startFrom = sarama.OffsetNewest
	}

	// Start consumers for each partition with fan in
	module.Log.Info("starting consumers",
		zap.String("topic", module.offsetsTopic),
		zap.Int("count", len(partitions)),
	)
	for _, partition := range partitions {
		pconsumer, err := consumer.ConsumePartition(module.offsetsTopic, partition, startFrom)
		if err != nil {
			module.Log.Error("failed to consume partition",
				zap.String("topic", module.offsetsTopic),
				zap.Int32("partition", partition),
				zap.String("error", err.Error()),
			)
			return err
		}
		module.running.Add(1)
		go module.partitionConsumer(pconsumer, nil)
	}

	if module.backfillEarliest {
		module.Log.Debug("backfilling consumer offsets")
		// Note: since we are consuming each partition twice,
		// we need a second consumer instance
		consumer, err := client.NewConsumerFromClient()
		if err != nil {
			module.Log.Error("failed to get new consumer", zap.Error(err))
			client.Close()
			return err
		}

		waiting := len(partitions)
		backfillStartedChan := make(chan error)
		for _, partition := range partitions {
			go func(partition int32) {
				backfillStartedChan <- module.startBackfillPartitionConsumer(partition, client, consumer)
			}(partition)
		}
		for waiting > 0 {
			select {
			case err := <-backfillStartedChan:
				waiting--
				if err != nil {
					return err
				}
			case <-module.quitChannel:
				return nil
			}
		}
	}

	return nil
}

func (module *KafkaClient) processConsumerOffsetsMessage(msg *sarama.ConsumerMessage) {
	logger := module.Log.With(
		zap.String("offset_topic", msg.Topic),
		zap.Int32("offset_partition", msg.Partition),
		zap.Int64("offset_offset", msg.Offset),
	)

	var keyver int16
	keyBuffer := bytes.NewBuffer(msg.Key)
	err := binary.Read(keyBuffer, binary.BigEndian, &keyver)
	if err != nil {
		logger.Warn("failed to decode",
			zap.String("reason", "no key version"),
		)
		return
	}

	switch keyver {
	case 0, 1:
		module.decodeKeyAndOffset(msg.Offset, keyBuffer, msg.Value, logger)
	case 2:
		module.decodeGroupMetadata(keyBuffer, msg.Value, logger)
	default:
		logger.Warn("failed to decode",
			zap.String("reason", "key version"),
			zap.Int16("version", keyver),
		)
	}
}

func readString(buf *bytes.Buffer) (string, error) { // nolint:interfacer
	var strlen int16
	err := binary.Read(buf, binary.BigEndian, &strlen)
	if err != nil {
		return "", err
	}
	if strlen == -1 {
		return "", nil
	}

	strbytes := make([]byte, strlen)
	n, err := buf.Read(strbytes)
	if (err != nil) || (n != int(strlen)) {
		return "", errors.New("string underflow")
	}
	return string(strbytes), nil
}

func readCompactString(buf *bytes.Buffer) (string, error) { // nolint:interfacer
	var strlen uint8
	err := binary.Read(buf, binary.BigEndian, &strlen)
	if err != nil {
		return "", err
	}

	// For compact strings, length 0 means null, length 1 means empty string
	if strlen <= 1 {
		return "", nil // null or empty string
	}

	// For actual content, we need to read (length - 1) bytes
	actualLength := int(strlen - 1)
	strbytes := make([]byte, actualLength)
	n, err := buf.Read(strbytes)
	if (err != nil) || (n != actualLength) {
		return "", errors.New("compact string underflow")
	}
	return string(strbytes), nil
}

func (module *KafkaClient) acceptConsumerGroup(group string) bool {
	if (module.groupAllowlist != nil) && (!module.groupAllowlist.MatchString(group)) {
		return false
	}
	if (module.groupDenylist != nil) && module.groupDenylist.MatchString(group) {
		return false
	}
	return true
}

func (module *KafkaClient) decodeKeyAndOffset(offsetOrder int64, keyBuffer *bytes.Buffer, value []byte, logger *zap.Logger) {
	// Version 0 and 1 keys are decoded the same way
	offsetKey, errorAt := decodeOffsetKeyV0(keyBuffer)
	if errorAt != "" {
		logger.Warn("failed to decode",
			zap.String("message_type", "offset"),
			zap.String("group", offsetKey.Group),
			zap.String("topic", offsetKey.Topic),
			zap.Int32("partition", offsetKey.Partition),
			zap.String("reason", errorAt),
		)
		return
	}

	offsetLogger := logger.With(
		zap.String("message_type", "offset"),
		zap.String("group", offsetKey.Group),
		zap.String("topic", offsetKey.Topic),
		zap.Int32("partition", offsetKey.Partition),
	)

	if !module.acceptConsumerGroup(offsetKey.Group) {
		offsetLogger.Debug("dropped", zap.String("reason", "allowlist"))
		return
	}

	if len(value) == 0 {
		// Tombstone message - we don't handle them for now
		logger.Debug("dropped tombstone")
		return
	}

	var valueVersion int16
	valueBuffer := bytes.NewBuffer(value)
	err := binary.Read(valueBuffer, binary.BigEndian, &valueVersion)
	if err != nil {
		offsetLogger.Warn("failed to decode",
			zap.String("reason", "no value version"),
		)
		return
	}

	switch valueVersion {
	case 0, 1:
		module.decodeAndSendOffset(offsetOrder, offsetKey, valueBuffer, offsetLogger, decodeOffsetValueV0)
	case 3:
		module.decodeAndSendOffset(offsetOrder, offsetKey, valueBuffer, offsetLogger, decodeOffsetValueV3)
	case 4:
		module.decodeAndSendOffset(offsetOrder, offsetKey, valueBuffer, offsetLogger, decodeOffsetValueV4)
	default:
		offsetLogger.Warn("failed to decode",
			zap.String("reason", "value version"),
			zap.Int16("version", valueVersion),
		)
	}
}

func (module *KafkaClient) decodeAndSendOffset(offsetOrder int64, offsetKey offsetKey, valueBuffer *bytes.Buffer, logger *zap.Logger, decoder func(*bytes.Buffer) (offsetValue, string)) {
	offsetValue, errorAt := decoder(valueBuffer)
	if errorAt != "" {
		logger.Warn("failed to decode",
			zap.Int64("offset", offsetValue.Offset),
			zap.Int64("timestamp", offsetValue.Timestamp),
			zap.String("reason", errorAt),
		)
		return
	}

	partitionOffset := &protocol.StorageRequest{
		RequestType: protocol.StorageSetConsumerOffset,
		Cluster:     module.cluster,
		Topic:       offsetKey.Topic,
		Partition:   offsetKey.Partition,
		Group:       offsetKey.Group,
		Timestamp:   offsetValue.Timestamp,
		Offset:      offsetValue.Offset,
		Order:       offsetOrder,
	}
	logger.Debug("consumer offset",
		zap.Int64("offset", offsetValue.Offset),
		zap.Int64("timestamp", offsetValue.Timestamp),
	)
	helpers.TimeoutSendStorageRequest(module.App.StorageChannel, partitionOffset, 1)
}

func (module *KafkaClient) decodeGroupMetadata(keyBuffer *bytes.Buffer, value []byte, logger *zap.Logger) {
	group, err := readString(keyBuffer)
	if err != nil {
		logger.Warn("failed to decode",
			zap.String("message_type", "metadata"),
			zap.String("reason", "group"),
		)
		return
	}

	if len(value) == 0 {
		// Tombstone message - group deleted
		logger.Debug("removing consumer group due to tombstone")
		deleteMessage := &protocol.StorageRequest{
			RequestType: protocol.StorageSetDeleteGroup,
			Cluster:     module.cluster,
			Group:       group,
		}
		helpers.TimeoutSendStorageRequest(module.App.StorageChannel, deleteMessage, 1)

		httpserver.DeleteConsumerMetrics(module.name, group)
		return
	}

	var valueVersion int16
	valueBuffer := bytes.NewBuffer(value)
	err = binary.Read(valueBuffer, binary.BigEndian, &valueVersion)
	if err != nil {
		logger.Warn("failed to decode",
			zap.String("message_type", "metadata"),
			zap.String("group", group),
			zap.String("reason", "no value version"),
		)
		return
	}

	switch valueVersion {
	case 0, 1, 2, 3:
		module.decodeAndSendGroupMetadata(valueVersion, group, valueBuffer, logger.With(
			zap.String("message_type", "metadata"),
			zap.String("group", group),
		))
	default:
		logger.Warn("failed to decode",
			zap.String("message_type", "metadata"),
			zap.String("group", group),
			zap.String("reason", "value version"),
			zap.Int16("version", valueVersion),
		)
	}
}

func (module *KafkaClient) decodeAndSendGroupMetadata(valueVersion int16, group string, valueBuffer *bytes.Buffer, logger *zap.Logger) {
	var metadataHeader metadataHeader
	var errorAt string
	switch valueVersion {
	case 2, 3:
		metadataHeader, errorAt = decodeMetadataValueHeaderV2(valueBuffer)
	default:
		metadataHeader, errorAt = decodeMetadataValueHeader(valueBuffer)
	}
	metadataLogger := logger.With(
		zap.String("protocol_type", metadataHeader.ProtocolType),
		zap.Int32("generation", metadataHeader.Generation),
		zap.String("protocol", metadataHeader.Protocol),
		zap.String("leader", metadataHeader.Leader),
		zap.Int64("current_state_timestamp", metadataHeader.CurrentStateTimestamp),
	)
	if errorAt != "" {
		metadataLogger.Warn("failed to decode",
			zap.String("reason", errorAt),
		)
		return
	}
	metadataLogger.Debug("group metadata")
	if metadataHeader.ProtocolType != "consumer" {
		metadataLogger.Debug("skipped metadata because of unknown protocolType")
		return
	}

	var memberCount int32
	err := binary.Read(valueBuffer, binary.BigEndian, &memberCount)
	if err != nil {
		metadataLogger.Warn("failed to decode",
			zap.String("reason", "no member size"),
		)
		return
	}

	// If memberCount is zero, clear all ownership
	if memberCount == 0 {
		metadataLogger.Debug("clear owners")
		helpers.TimeoutSendStorageRequest(module.App.StorageChannel, &protocol.StorageRequest{
			RequestType: protocol.StorageClearConsumerOwners,
			Cluster:     module.cluster,
			Group:       group,
		}, 1)
		return
	}

	count := int(memberCount)
	for i := 0; i < count; i++ {
		member, errorAt := decodeMetadataMember(valueBuffer, valueVersion)
		if errorAt != "" {
			metadataLogger.Warn("failed to decode",
				zap.String("reason", errorAt),
			)
			return
		}

		for topic, partitions := range member.Assignment {
			for _, partition := range partitions {
				helpers.TimeoutSendStorageRequest(module.App.StorageChannel, &protocol.StorageRequest{
					RequestType: protocol.StorageSetConsumerOwner,
					Cluster:     module.cluster,
					Topic:       topic,
					Partition:   partition,
					Group:       group,
					Owner:       member.ClientHost,
					ClientID:    member.ClientID,
				}, 1)
			}
		}
	}
}

func decodeMetadataValueHeader(buf *bytes.Buffer) (metadataHeader, string) {
	var err error
	metadataHeader := metadataHeader{}

	metadataHeader.ProtocolType, err = readString(buf)
	if err != nil {
		return metadataHeader, "protocol_type"
	}
	err = binary.Read(buf, binary.BigEndian, &metadataHeader.Generation)
	if err != nil {
		return metadataHeader, "generation"
	}
	metadataHeader.Protocol, err = readString(buf)
	if err != nil {
		return metadataHeader, "protocol"
	}
	metadataHeader.Leader, err = readString(buf)
	if err != nil {
		return metadataHeader, "leader"
	}
	return metadataHeader, ""
}

func decodeMetadataValueHeaderV2(buf *bytes.Buffer) (metadataHeader, string) {
	var err error
	metadataHeader := metadataHeader{}

	metadataHeader.ProtocolType, err = readString(buf)
	if err != nil {
		return metadataHeader, "protocol_type"
	}
	err = binary.Read(buf, binary.BigEndian, &metadataHeader.Generation)
	if err != nil {
		return metadataHeader, "generation"
	}
	metadataHeader.Protocol, err = readString(buf)
	if err != nil {
		return metadataHeader, "protocol"
	}
	metadataHeader.Leader, err = readString(buf)
	if err != nil {
		return metadataHeader, "leader"
	}
	err = binary.Read(buf, binary.BigEndian, &metadataHeader.CurrentStateTimestamp)
	if err != nil {
		return metadataHeader, "current_state_timestamp"
	}
	return metadataHeader, ""
}

func decodeGroupInstanceID(buf *bytes.Buffer, memberVersion int16) (string, error) {
	if memberVersion == 3 {
		return readString(buf)
	}
	return "", nil
}

func decodeMetadataMember(buf *bytes.Buffer, memberVersion int16) (metadataMember, string) {
	var err error
	memberMetadata := metadataMember{}

	memberMetadata.MemberID, err = readString(buf)
	if err != nil {
		return memberMetadata, "member_id"
	}
	memberMetadata.GroupInstanceID, err = decodeGroupInstanceID(buf, memberVersion)
	if err != nil {
		return memberMetadata, "group_instance_id"
	}
	memberMetadata.ClientID, err = readString(buf)
	if err != nil {
		return memberMetadata, "client_id"
	}
	memberMetadata.ClientHost, err = readString(buf)
	if err != nil {
		return memberMetadata, "client_host"
	}
	if memberVersion >= 1 {
		err = binary.Read(buf, binary.BigEndian, &memberMetadata.RebalanceTimeout)
		if err != nil {
			return memberMetadata, "rebalance_timeout"
		}
	}
	err = binary.Read(buf, binary.BigEndian, &memberMetadata.SessionTimeout)
	if err != nil {
		return memberMetadata, "session_timeout"
	}

	var subscriptionBytes int32
	err = binary.Read(buf, binary.BigEndian, &subscriptionBytes)
	if err != nil {
		return memberMetadata, "subscription_bytes"
	}
	if subscriptionBytes > 0 {
		buf.Next(int(subscriptionBytes))
	}

	var assignmentBytes int32
	err = binary.Read(buf, binary.BigEndian, &assignmentBytes)
	if err != nil {
		return memberMetadata, "assignment_bytes"
	}

	if assignmentBytes > 0 {
		assignmentData := buf.Next(int(assignmentBytes))
		assignmentBuf := bytes.NewBuffer(assignmentData)
		var consumerProtocolVersion int16
		err = binary.Read(assignmentBuf, binary.BigEndian, &consumerProtocolVersion)
		if err != nil {
			return memberMetadata, "consumer_protocol_version"
		}
		if consumerProtocolVersion < 0 {
			return memberMetadata, "consumer_protocol_version"
		}
		assignment, errorAt := decodeMemberAssignmentV0(assignmentBuf)
		if errorAt != "" {
			return memberMetadata, "assignment"
		}
		memberMetadata.Assignment = assignment
	}

	return memberMetadata, ""
}

func decodeMemberAssignmentV0(buf *bytes.Buffer) (map[string][]int32, string) {
	var err error
	var topics map[string][]int32
	var numTopics, numPartitions, partitionID, userDataLen int32

	err = binary.Read(buf, binary.BigEndian, &numTopics)
	if err != nil {
		return topics, "assignment_topic_count"
	}

	topicCount := int(numTopics)
	topics = make(map[string][]int32, numTopics)
	for i := 0; i < topicCount; i++ {
		topicName, err := readString(buf)
		if err != nil {
			return topics, "topic_name"
		}

		err = binary.Read(buf, binary.BigEndian, &numPartitions)
		if err != nil {
			return topics, "assignment_partition_count"
		}
		partitionCount := int(numPartitions)
		topics[topicName] = make([]int32, numPartitions)
		for j := 0; j < partitionCount; j++ {
			err = binary.Read(buf, binary.BigEndian, &partitionID)
			if err != nil {
				return topics, "assignment_partition_id"
			}
			topics[topicName][j] = partitionID
		}
	}

	err = binary.Read(buf, binary.BigEndian, &userDataLen)
	if err != nil {
		return topics, "user_bytes"
	}
	if userDataLen > 0 {
		buf.Next(int(userDataLen))
	}

	return topics, ""
}

func decodeOffsetKeyV0(buf *bytes.Buffer) (offsetKey, string) {
	var err error
	offsetKey := offsetKey{}

	offsetKey.Group, err = readString(buf)
	if err != nil {
		return offsetKey, "group"
	}
	offsetKey.Topic, err = readString(buf)
	if err != nil {
		return offsetKey, "topic"
	}
	err = binary.Read(buf, binary.BigEndian, &offsetKey.Partition)
	if err != nil {
		return offsetKey, "partition"
	}
	return offsetKey, ""
}

// Error constants for offset value decoding
const (
	errOffset      = "offset"
	errLeaderEpoch = "leaderEpoch"
	errMetadata    = "metadata"
	errTimestamp   = "timestamp"
)

func decodeOffsetValueV0(valueBuffer *bytes.Buffer) (offsetValue, string) {
	var err error
	offsetValue := offsetValue{}

	err = binary.Read(valueBuffer, binary.BigEndian, &offsetValue.Offset)
	if err != nil {
		return offsetValue, errOffset
	}
	_, err = readString(valueBuffer)
	if err != nil {
		return offsetValue, errMetadata
	}
	err = binary.Read(valueBuffer, binary.BigEndian, &offsetValue.Timestamp)
	if err != nil {
		return offsetValue, errTimestamp
	}
	return offsetValue, ""
}

func decodeOffsetValueV3(valueBuffer *bytes.Buffer) (offsetValue, string) {
	var err error
	offsetValue := offsetValue{}

	err = binary.Read(valueBuffer, binary.BigEndian, &offsetValue.Offset)
	if err != nil {
		return offsetValue, errOffset
	}
	var leaderEpoch int32
	err = binary.Read(valueBuffer, binary.BigEndian, &leaderEpoch)
	if err != nil {
		return offsetValue, errLeaderEpoch
	}
	_, err = readString(valueBuffer)
	if err != nil {
		return offsetValue, errMetadata
	}
	err = binary.Read(valueBuffer, binary.BigEndian, &offsetValue.Timestamp)
	if err != nil {
		return offsetValue, errTimestamp
	}
	return offsetValue, ""
}

func decodeOffsetValueV4(valueBuffer *bytes.Buffer) (offsetValue, string) {
	var err error
	offsetValue := offsetValue{}

	// Read offset (8 bytes)
	err = binary.Read(valueBuffer, binary.BigEndian, &offsetValue.Offset)
	if err != nil {
		return offsetValue, errOffset
	}

	// Read leader epoch (4 bytes)
	var leaderEpoch int32
	err = binary.Read(valueBuffer, binary.BigEndian, &leaderEpoch)
	if err != nil {
		return offsetValue, errLeaderEpoch
	}

	// V4 uses compact strings for metadata
	_, err = readCompactString(valueBuffer)
	if err != nil {
		return offsetValue, errMetadata
	}

	// Read timestamp (8 bytes)
	err = binary.Read(valueBuffer, binary.BigEndian, &offsetValue.Timestamp)
	if err != nil {
		return offsetValue, errTimestamp
	}

	// Skip tagged fields as we only need offset and timestamp
	return offsetValue, ""
}
