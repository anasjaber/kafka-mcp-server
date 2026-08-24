package kafka

import (
	"context"
	"errors"
	"fmt"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"github.com/testcontainers/testcontainers-go/modules/kafka"
	"github.com/tuannvm/kafka-mcp-server/internal/config"
	"github.com/twmb/franz-go/pkg/kerr"
	"github.com/twmb/franz-go/pkg/kgo"
	"github.com/twmb/franz-go/pkg/kmsg"
)

// createTestTopic creates a topic up front and fails the test if it cannot.
// The confluent-local test broker does not auto-create on produce, so without
// this the very first ProduceMessage returns UNKNOWN_TOPIC_OR_PARTITION and the
// round-trip test dies before it reaches the consume/commit assertions it
// exists to make. Tolerates TOPIC_ALREADY_EXISTS so reruns against a surviving
// container are idempotent.
func createTestTopic(t *testing.T, client *Client, topic string) {
	t.Helper()

	req := kmsg.NewCreateTopicsRequest()
	reqTopic := kmsg.NewCreateTopicsRequestTopic()
	reqTopic.Topic = topic
	reqTopic.NumPartitions = 1
	reqTopic.ReplicationFactor = 1
	req.Topics = append(req.Topics, reqTopic)

	resp, err := req.RequestWith(context.Background(), client.kgoClient)
	require.NoError(t, err, "CreateTopics request should succeed")

	for _, topicResp := range resp.Topics {
		err := kerr.ErrorForCode(topicResp.ErrorCode)
		if err != nil && err != kerr.TopicAlreadyExists {
			t.Fatalf("creating test topic %q: %v", topic, err)
		}
	}
}

var testKafkaContainer *kafka.KafkaContainer
var testKafkaBrokers []string

// setupKafkaContainer starts a Kafka container for integration tests.
func setupKafkaContainer(ctx context.Context) error {
	// Skip if running in CI without Docker, or if explicitly disabled.
	//
	// NOTE: CI=true skips the container outright, so every broker-backed test in
	// this file (TestNewClient_Connection, TestProduceConsume_RoundTrip,
	// TestListTopics) is SKIPPED in CI and gates nothing there. They only run
	// locally, against a real broker. Removing this skip requires CI to provide
	// a Docker daemon for testcontainers.
	if os.Getenv("CI") == "true" || os.Getenv("SKIP_KAFKA_TESTS") == "true" {
		return fmt.Errorf("skipping Kafka container setup")
	}

	// Use default Kafka version provided by testcontainers-go
	kc, err := kafka.Run(ctx,
		"confluentinc/confluent-local:7.5.0",
		kafka.WithClusterID("test-cluster"),
	)
	if err != nil {
		return fmt.Errorf("failed to start Kafka container: %w", err)
	}
	testKafkaContainer = kc

	brokers, err := kc.Brokers(ctx)
	if err != nil {
		teardownKafkaContainer(context.Background()) // Attempt cleanup
		return fmt.Errorf("failed to get Kafka brokers: %w", err)
	}
	testKafkaBrokers = brokers
	fmt.Printf("Kafka container started with brokers: %s\n", strings.Join(brokers, ","))
	return nil
}

// teardownKafkaContainer stops the Kafka container.
func teardownKafkaContainer(ctx context.Context) {
	if testKafkaContainer != nil {
		fmt.Println("Terminating Kafka container...")
		if err := testKafkaContainer.Terminate(ctx); err != nil {
			fmt.Printf("Failed to terminate Kafka container: %v\n", err)
		}
		testKafkaContainer = nil
		testKafkaBrokers = nil
	}
}

// TestMain manages the Kafka container lifecycle for the test suite.
func TestMain(m *testing.M) {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Minute) // Give ample time for container setup
	defer cancel()

	// Set a flag to indicate if Kafka container is available
	var kafkaAvailable = false

	// Try to set up Kafka container
	err := setupKafkaContainer(ctx)
	if err != nil {
		fmt.Printf("WARNING: Could not set up Kafka container, integration tests will be skipped: %v\n", err)
		// No need to fail - we'll just skip the tests that need Kafka
	} else {
		kafkaAvailable = true
	}

	// Run tests - they should check testKafkaBrokers/testKafkaContainer being nil
	exitCode := m.Run()

	// Teardown only if we successfully set up the container
	if kafkaAvailable {
		teardownKafkaContainer(context.Background())
	}

	os.Exit(exitCode)
}

// Helper function to create a test config pointing to the container
func getTestConfig() config.Config {
	return config.Config{
		KafkaBrokers:  testKafkaBrokers,
		KafkaClientID: "test-mcp-client",
		// Deliberately different from the client ID, so the round-trip test
		// proves commits land in the CONFIGURED group rather than in a group
		// named after the client.
		KafkaConsumerGroup: "test-mcp-group",
		// Manual commits, so TestProduceConsume_RoundTrip can commit explicitly.
		KafkaAutoCommit: false,
		// Add SASL/TLS config here if testing those features
	}
}

func TestNewClient_Connection(t *testing.T) {
	if testKafkaContainer == nil {
		t.Skip("Skipping test: Kafka container not available")
	}
	require.NotEmpty(t, testKafkaBrokers, "Kafka brokers should be set by TestMain")

	cfg := getTestConfig()
	client, err := NewClient(cfg)

	require.NoError(t, err, "NewClient should connect successfully")
	require.NotNil(t, client, "Client should not be nil")
	defer client.Close()

	// Ping is already done in NewClient, but we can assert no error occurred
	assert.NoError(t, err)
}

func TestProduceConsume_RoundTrip(t *testing.T) {
	if testKafkaContainer == nil {
		t.Skip("Skipping test: Kafka container not available")
	}
	require.NotEmpty(t, testKafkaBrokers, "Kafka brokers should be set by TestMain")

	cfg := getTestConfig()
	client, err := NewClient(cfg)
	require.NoError(t, err)
	require.NotNil(t, client)
	defer client.Close()

	ctx := context.Background()
	topic := "test-produce-consume"
	key := "test-key-1"
	value := "hello kafka " + time.Now().String()

	createTestTopic(t, client, topic)

	// Produce
	err = client.ProduceMessage(ctx, topic, []byte(key), []byte(value))
	require.NoError(t, err, "ProduceMessage should succeed")

	// Consume
	// Give Kafka a moment to process the message
	time.Sleep(2 * time.Second)

	// ConsumeMessages requires the client to be configured as a consumer group
	// NewClient already configures ConsumerGroup(cfg.KafkaClientID)
	messages, err := client.ConsumeMessages(ctx, []string{topic}, 1, false)
	require.NoError(t, err, "ConsumeMessages should succeed")
	require.Len(t, messages, 1, "Should consume exactly one message")

	consumedMsg := messages[0]
	assert.Equal(t, topic, consumedMsg.Topic)
	assert.Equal(t, key, consumedMsg.Key)
	assert.Equal(t, value, consumedMsg.Value)
	assert.True(t, consumedMsg.Offset >= 0, "Offset should be non-negative")
	assert.True(t, consumedMsg.Timestamp > 0, "Timestamp should be positive")

	// A second consume must be refused while this batch is uncommitted. The
	// bounded context is a safety net: if the guard ever regresses this call
	// polls an empty topic and would otherwise block until the test timeout.
	// The assertion on the message is what distinguishes the guard's refusal
	// from that deadline.
	guardCtx, cancelGuard := context.WithTimeout(ctx, 15*time.Second)
	defer cancelGuard()
	_, err = client.ConsumeMessages(guardCtx, []string{topic}, 1, false)
	require.Error(t, err, "A second consume must fail while the first batch is outstanding")
	assert.Contains(t, err.Error(), "commit_offsets", "the refusal must come from the outstanding-batch guard, not from a timeout")

	// Auto-commit is off for this config, so commit the processed offset explicitly.
	result, err := client.CommitOffsets(ctx, []TopicPartitionOffset{{
		Topic:     consumedMsg.Topic,
		Partition: consumedMsg.Partition,
		Offset:    consumedMsg.Offset,
	}})
	require.NoError(t, err, "Committing offsets should succeed")
	require.Len(t, result.Committed, 1)
	assert.Empty(t, result.Withheld)

	// Ask the broker what it actually stored. Asserting only that CommitOffsets
	// returned nil proves nothing: `return nil` would pass that. The group's
	// committed offset is the next offset to read, so it must be last+1.
	stored := fetchCommittedOffset(t, client, consumerGroup(cfg), topic, consumedMsg.Partition)
	assert.Equal(t, consumedMsg.Offset+1, stored,
		"the broker must hold the committed offset, not just a nil error")

	// The batch is committed, so it is no longer outstanding and the next
	// consume is allowed. Checked as state rather than by consuming again:
	// the topic is now empty, so another poll would just block.
	client.mu.Lock()
	outstanding := client.outstanding
	client.mu.Unlock()
	assert.Empty(t, outstanding, "A successful commit must release the outstanding batch")
}

// fetchCommittedOffset reads back what the broker stored for a group, so a
// commit can be proven rather than assumed. Returns -1 when nothing is stored.
func fetchCommittedOffset(t *testing.T, client *Client, group, topic string, partition int32) int64 {
	t.Helper()

	offsets, err := client.fetchGroupOffsetsAndLag(context.Background(), group)
	require.NoError(t, err, "fetching committed offsets for group %q should succeed", group)

	for _, o := range offsets {
		if o.Topic == topic && o.Partition == partition {
			return o.CommitOffset
		}
	}
	return -1
}

// TestCommitFromAnotherProcess reproduces the pooled-deployment topology that
// broke production: the worker's gateway runs several server processes for one
// connection, so consume_messages and commit_offsets can land on DIFFERENT
// processes. The second Client here IS that other process — same config, no
// shared state. Before consumers became transient, the consuming client's
// group membership outlived the poll, and the memberless commit from the
// other process was refused with UNKNOWN_MEMBER_ID.
func TestCommitFromAnotherProcess(t *testing.T) {
	if testKafkaContainer == nil {
		t.Skip("Skipping test: Kafka container not available")
	}
	require.NotEmpty(t, testKafkaBrokers, "Kafka brokers should be set by TestMain")

	cfg := getTestConfig()
	// Its own group, so this test's offsets cannot interfere with the
	// round-trip test's, whichever order they run in.
	cfg.KafkaConsumerGroup = "test-cross-process-group"

	consumerProc, err := NewClient(cfg)
	require.NoError(t, err)
	defer consumerProc.Close()
	committerProc, err := NewClient(cfg)
	require.NoError(t, err)
	defer committerProc.Close()

	ctx := context.Background()
	topic := "test-cross-process-commit"
	createTestTopic(t, consumerProc, topic)
	require.NoError(t, consumerProc.ProduceMessage(ctx, topic, []byte("k1"), []byte("first")))
	require.NoError(t, consumerProc.ProduceMessage(ctx, topic, []byte("k2"), []byte("second")))
	time.Sleep(2 * time.Second)

	messages, err := consumerProc.ConsumeMessages(ctx, []string{topic}, 1, false)
	require.NoError(t, err)
	require.Len(t, messages, 1)
	assert.Equal(t, "first", messages[0].Value)

	// The other process never consumed and holds no outstanding batch; its
	// commit must still land.
	result, err := committerProc.CommitOffsets(ctx, []TopicPartitionOffset{{
		Topic:     messages[0].Topic,
		Partition: messages[0].Partition,
		Offset:    messages[0].Offset,
	}})
	require.NoError(t, err, "a commit from a process that did not consume must succeed")
	require.Len(t, result.Committed, 1)

	// Proven on the broker, not by a nil error.
	stored := fetchCommittedOffset(t, committerProc, "test-cross-process-group", topic, messages[0].Partition)
	assert.Equal(t, messages[0].Offset+1, stored)

	// The next consume resumes PAST the committed message. The consuming
	// process still holds its own outstanding-batch ledger for the first
	// batch — the commit happened elsewhere — so discard it, exactly as a
	// caller resuming work on another pooled process would.
	messages2, err := consumerProc.ConsumeMessages(ctx, []string{topic}, 1, true)
	require.NoError(t, err)
	require.Len(t, messages2, 1)
	assert.Equal(t, "second", messages2[0].Value, "the committed message must not be re-delivered")
}

// TestPlanCommit_NoOutstandingBatch covers the fallback path, where the server
// has no record of handing these offsets out (a restart mid-processing, or a
// caller committing offsets obtained elsewhere). There is nothing to detect a
// gap against, so the highest offset wins and the leader epoch is honestly
// reported as unknown.
func TestPlanCommit_NoOutstandingBatch(t *testing.T) {
	tests := []struct {
		name     string
		offsets  []TopicPartitionOffset
		expected map[string]map[int32]kgo.EpochOffset
	}{
		{
			name:    "commits last processed offset plus one",
			offsets: []TopicPartitionOffset{{Topic: "orders", Partition: 3, Offset: 41}},
			expected: map[string]map[int32]kgo.EpochOffset{
				"orders": {3: {Epoch: -1, Offset: 42}},
			},
		},
		{
			name:    "offset zero commits one",
			offsets: []TopicPartitionOffset{{Topic: "orders", Partition: 0, Offset: 0}},
			expected: map[string]map[int32]kgo.EpochOffset{
				"orders": {0: {Epoch: -1, Offset: 1}},
			},
		},
		{
			name: "groups multiple topics and partitions",
			offsets: []TopicPartitionOffset{
				{Topic: "orders", Partition: 0, Offset: 10},
				{Topic: "orders", Partition: 1, Offset: 20},
				{Topic: "events", Partition: 0, Offset: 5},
			},
			expected: map[string]map[int32]kgo.EpochOffset{
				"orders": {0: {Epoch: -1, Offset: 11}, 1: {Epoch: -1, Offset: 21}},
				"events": {0: {Epoch: -1, Offset: 6}},
			},
		},
		{
			name: "highest offset wins for a repeated partition",
			offsets: []TopicPartitionOffset{
				{Topic: "orders", Partition: 0, Offset: 10},
				{Topic: "orders", Partition: 0, Offset: 99},
			},
			expected: map[string]map[int32]kgo.EpochOffset{
				"orders": {0: {Epoch: -1, Offset: 100}},
			},
		},
		{
			// A plain map assignment would let the LAST entry win and commit 11,
			// silently rewinding the group and re-delivering offsets 11..99.
			name: "out-of-order batch never commits backwards",
			offsets: []TopicPartitionOffset{
				{Topic: "orders", Partition: 0, Offset: 99},
				{Topic: "orders", Partition: 0, Offset: 10},
				{Topic: "orders", Partition: 0, Offset: 55},
			},
			expected: map[string]map[int32]kgo.EpochOffset{
				"orders": {0: {Epoch: -1, Offset: 100}},
			},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			commits, result := planCommit(nil, tt.offsets)
			assert.Equal(t, tt.expected, commits)
			assert.Empty(t, result.Withheld, "nothing can be withheld when there is no batch to compare against")
		})
	}
}

// batchOf builds an outstanding batch for one topic/partition from
// offset:epoch pairs, in the order given.
func batchOf(topic string, partition int32, offsets ...offsetEpoch) outstandingBatch {
	return outstandingBatch{topic: {partition: offsets}}
}

// TestPlanCommit_StopsAtGap is the finding this whole mechanism exists for.
// Offsets 40, 41 and 42 were handed out; 41 FAILED to process, so the caller
// reports 40 and 42. Committing the numerically highest (43) tells Kafka that
// 41 is done, and it is never redelivered - silent, permanent data loss on the
// one record that actually needs a retry.
func TestPlanCommit_StopsAtGap(t *testing.T) {
	batch := batchOf("orders", 0,
		offsetEpoch{offset: 40, epoch: 7},
		offsetEpoch{offset: 41, epoch: 7},
		offsetEpoch{offset: 42, epoch: 7},
	)

	commits, result := planCommit(batch, []TopicPartitionOffset{
		{Topic: "orders", Partition: 0, Offset: 40},
		{Topic: "orders", Partition: 0, Offset: 42},
	})

	assert.Equal(t, map[string]map[int32]kgo.EpochOffset{
		"orders": {0: {Epoch: 7, Offset: 41}},
	}, commits, "must commit up to the hole (41), not past it (43)")

	require.Len(t, result.Committed, 1)
	assert.Equal(t, CommittedOffset{
		Topic: "orders", Partition: 0,
		LastProcessedOffset: 40, CommittedOffset: 41, LeaderEpoch: 7,
	}, result.Committed[0])

	require.Len(t, result.Withheld, 1, "offset 42 sits above the hole and must be reported, not silently dropped")
	assert.Equal(t, int64(42), result.Withheld[0].Offset)
	assert.Contains(t, result.Withheld[0].Reason, "41", "the reason must name the offset that blocked progress")
}

// TestPlanCommit_ContiguousBatchCommitsEverything is the happy path: no gap, so
// the whole batch is committed and nothing is withheld.
func TestPlanCommit_ContiguousBatchCommitsEverything(t *testing.T) {
	batch := batchOf("orders", 0,
		offsetEpoch{offset: 40, epoch: 7},
		offsetEpoch{offset: 41, epoch: 7},
		offsetEpoch{offset: 42, epoch: 8},
	)

	commits, result := planCommit(batch, []TopicPartitionOffset{
		{Topic: "orders", Partition: 0, Offset: 42},
		{Topic: "orders", Partition: 0, Offset: 40},
		{Topic: "orders", Partition: 0, Offset: 41},
	})

	assert.Equal(t, map[string]map[int32]kgo.EpochOffset{
		"orders": {0: {Epoch: 8, Offset: 43}},
	}, commits)
	assert.Empty(t, result.Withheld)
}

// TestPlanCommit_GapAtTheStartCommitsNothing covers the caller that failed the
// very first record of the batch: there is no contiguous prefix at all, so
// nothing may be committed and the whole report is withheld.
func TestPlanCommit_GapAtTheStartCommitsNothing(t *testing.T) {
	batch := batchOf("orders", 0,
		offsetEpoch{offset: 40, epoch: 7},
		offsetEpoch{offset: 41, epoch: 7},
	)

	commits, result := planCommit(batch, []TopicPartitionOffset{
		{Topic: "orders", Partition: 0, Offset: 41},
	})

	assert.Empty(t, commits, "offset 40 was never processed, so nothing may be committed")
	assert.Empty(t, result.Committed)
	require.Len(t, result.Withheld, 1)
	assert.Contains(t, result.Withheld[0].Reason, "40")
}

// TestPlanCommit_CommitsTheRealLeaderEpoch pins the epoch passthrough. A
// hardcoded -1 disables franz-go's log-truncation protection: the broker can no
// longer tell that the offset was read from a leader that has since been
// superseded, and accepts a commit for data that was truncated away.
func TestPlanCommit_CommitsTheRealLeaderEpoch(t *testing.T) {
	batch := batchOf("orders", 2, offsetEpoch{offset: 100, epoch: 12})

	commits, result := planCommit(batch, []TopicPartitionOffset{
		{Topic: "orders", Partition: 2, Offset: 100},
	})

	assert.Equal(t, int32(12), commits["orders"][2].Epoch, "the epoch the record was fetched under must be committed")
	require.Len(t, result.Committed, 1)
	assert.Equal(t, int32(12), result.Committed[0].LeaderEpoch)
}

// TestPlanCommit_OffsetOutsideBatchIsWithheld covers an offset the server never
// handed out. It cannot be tied to this batch's progress, so it is reported
// rather than committed on trust.
func TestPlanCommit_OffsetOutsideBatchIsWithheld(t *testing.T) {
	batch := batchOf("orders", 0, offsetEpoch{offset: 40, epoch: 3})

	commits, result := planCommit(batch, []TopicPartitionOffset{
		{Topic: "orders", Partition: 0, Offset: 40},
		{Topic: "orders", Partition: 0, Offset: 41},
	})

	assert.Equal(t, map[string]map[int32]kgo.EpochOffset{
		"orders": {0: {Epoch: 3, Offset: 41}},
	}, commits)
	require.Len(t, result.Withheld, 1)
	assert.Equal(t, int64(41), result.Withheld[0].Offset)
	assert.Contains(t, result.Withheld[0].Reason, "outstanding batch")
}

// TestPlanCommit_ResultReportsOnlyWhatWasSent is the truthfulness check. The
// old response iterated the caller's raw input, so inputs 99 and 10 on one
// partition were reported as "committed 100 and 11" when only 100 ever reached
// Kafka - the caller would believe offset 11 was durable when the group was
// sitting at 100.
func TestPlanCommit_ResultReportsOnlyWhatWasSent(t *testing.T) {
	commits, result := planCommit(nil, []TopicPartitionOffset{
		{Topic: "orders", Partition: 0, Offset: 99},
		{Topic: "orders", Partition: 0, Offset: 10},
	})

	assert.Equal(t, map[string]map[int32]kgo.EpochOffset{
		"orders": {0: {Epoch: -1, Offset: 100}},
	}, commits)
	require.Len(t, result.Committed, 1, "one commit was sent, so exactly one commit may be reported")
	assert.Equal(t, int64(100), result.Committed[0].CommittedOffset)
	assert.Equal(t, int64(99), result.Committed[0].LastProcessedOffset)
}

// TestPlanCommit_ResultIsStable guards the report against Go's randomised map
// iteration, which would otherwise reorder it between identical calls.
func TestPlanCommit_ResultIsStable(t *testing.T) {
	batch := outstandingBatch{
		"orders": {
			0: {{offset: 1, epoch: 1}, {offset: 2, epoch: 1}},
			1: {{offset: 5, epoch: 1}},
		},
		"events": {0: {{offset: 9, epoch: 1}}},
	}
	offsets := []TopicPartitionOffset{
		{Topic: "orders", Partition: 1, Offset: 5},
		{Topic: "events", Partition: 0, Offset: 9},
		{Topic: "orders", Partition: 0, Offset: 2},
	}

	_, first := planCommit(batch, offsets)
	for i := 0; i < 20; i++ {
		_, again := planCommit(batch, offsets)
		require.Equal(t, first, again, "the report must not depend on map iteration order")
	}
	assert.Equal(t, "events", first.Committed[0].Topic)
}

func TestCommitOffsets_NoOffsets(t *testing.T) {
	client := &Client{}
	result, err := client.CommitOffsets(context.Background(), nil)
	assert.Error(t, err, "Committing an empty offset list should fail before touching the client")
	assert.Nil(t, result)
}

// TestBeginBatch_RejectsSecondConsumeWhileOutstanding covers the interleaving
// this state exists to stop: consume_messages and commit_offsets are separate
// calls over ONE process-wide consumer, so a second consumer would be handed
// the next records while the first caller's batch is still uncommitted - and
// either caller's commit would then advance the other's progress.
func TestBeginBatch_RejectsSecondConsumeWhileOutstanding(t *testing.T) {
	client := &Client{outstanding: batchOf("orders", 0,
		offsetEpoch{offset: 40, epoch: 1},
		offsetEpoch{offset: 41, epoch: 1},
	)}

	err := client.beginBatch(false)

	require.Error(t, err, "a second consume must fail loudly while a batch is outstanding")
	assert.Contains(t, err.Error(), "commit_offsets", "the error must tell the caller how to proceed")
	assert.Contains(t, err.Error(), "discard_outstanding", "the error must name the override")
	assert.Contains(t, err.Error(), "orders[0] offsets 40-41", "the error must say which messages are outstanding")
	assert.NotNil(t, client.outstanding, "a rejected consume must not clear the batch it rejected for")
}

// TestBeginBatch_DiscardOverridesOutstanding covers the deliberate escape
// hatch: the caller says it is abandoning the batch, so consumption proceeds
// and the abandoned offsets are forgotten rather than committed.
func TestBeginBatch_DiscardOverridesOutstanding(t *testing.T) {
	client := &Client{outstanding: batchOf("orders", 0, offsetEpoch{offset: 40, epoch: 1})}

	require.NoError(t, client.beginBatch(true))
	assert.Empty(t, client.outstanding, "the discarded batch must not linger and be committed later")
	assert.True(t, client.consuming)
}

// TestBeginBatch_RejectsConcurrentConsume covers the window the outstanding
// batch alone cannot: while a poll is in flight the batch it will produce does
// not exist yet, so a second caller would sail past the outstanding check and
// both would poll the same consumer.
func TestBeginBatch_RejectsConcurrentConsume(t *testing.T) {
	client := &Client{}
	require.NoError(t, client.beginBatch(false))

	err := client.beginBatch(false)
	require.Error(t, err, "a consume must fail while another is already polling")
	assert.Contains(t, err.Error(), "already in flight")

	// Once the first call finishes, the next one is allowed again.
	client.endBatch(nil)
	assert.NoError(t, client.beginBatch(false))
}

// TestEndBatch_SortsOffsets pins the invariant planCommit depends on: it walks
// each partition's offsets in ascending order to find the gap, so an
// out-of-order batch would report a gap that is not there.
func TestEndBatch_SortsOffsets(t *testing.T) {
	client := &Client{}
	client.endBatch(batchOf("orders", 0,
		offsetEpoch{offset: 42, epoch: 1},
		offsetEpoch{offset: 40, epoch: 1},
		offsetEpoch{offset: 41, epoch: 1},
	))

	assert.Equal(t, []offsetEpoch{
		{offset: 40, epoch: 1},
		{offset: 41, epoch: 1},
		{offset: 42, epoch: 1},
	}, client.outstanding["orders"][0])
}

// fetchOf builds a synthetic fetch result, which is how the record-handling
// path gets tested without a broker.
func fetchOf(topic string, partition int32, records ...*kgo.Record) kgo.FetchTopic {
	for _, rec := range records {
		rec.Topic = topic
		rec.Partition = partition
	}
	return kgo.FetchTopic{
		Topic:      topic,
		Partitions: []kgo.FetchPartition{{Partition: partition, Records: records}},
	}
}

// TestCollectMessages_FiltersTopicsNotRequested covers the subscription leak.
// AddConsumeTopics accumulates a union that outlives the call which added it,
// so after consume_messages(["A"]) a later consume_messages(["B"]) still
// fetches topic A records. Returning them answers a question the caller did not
// ask, and the caller then commits offsets for a topic it knows nothing about.
func TestCollectMessages_FiltersTopicsNotRequested(t *testing.T) {
	fetches := kgo.Fetches{{Topics: []kgo.FetchTopic{
		fetchOf("A", 0, &kgo.Record{Offset: 1, Value: []byte("a1")}),
		fetchOf("B", 0, &kgo.Record{Offset: 7, Value: []byte("b7")}),
	}}}

	messages, batch, skipped := collectMessages(fetches, []string{"B"}, 10)

	require.Len(t, messages, 1, "only topic B was requested")
	assert.Equal(t, "B", messages[0].Topic)
	assert.Equal(t, int64(7), messages[0].Offset)
	assert.Equal(t, 1, skipped)
	assert.NotContains(t, batch, "A", "an unrequested topic must not enter the outstanding batch either")
}

// TestCollectMessages_CapturesLeaderEpoch pins the epoch capture at its source.
// Without it there is nothing for the commit to send but -1.
func TestCollectMessages_CapturesLeaderEpoch(t *testing.T) {
	fetches := kgo.Fetches{{Topics: []kgo.FetchTopic{
		fetchOf("orders", 3,
			&kgo.Record{Offset: 40, LeaderEpoch: 9},
			&kgo.Record{Offset: 41, LeaderEpoch: 9},
		),
	}}}

	messages, batch, _ := collectMessages(fetches, []string{"orders"}, 10)

	require.Len(t, messages, 2)
	assert.Equal(t, int32(9), messages[0].LeaderEpoch)
	assert.Equal(t, []offsetEpoch{
		{offset: 40, epoch: 9},
		{offset: 41, epoch: 9},
	}, batch["orders"][3], "the batch carries the epoch through to the commit")
}

// TestCollectMessages_HonoursMaxMessages keeps the truncation bound intact, and
// pins that untruncated records stay out of the outstanding batch: a batch
// entry for a record the caller never saw would be a gap it can never fill.
func TestCollectMessages_HonoursMaxMessages(t *testing.T) {
	fetches := kgo.Fetches{{Topics: []kgo.FetchTopic{
		fetchOf("orders", 0,
			&kgo.Record{Offset: 1},
			&kgo.Record{Offset: 2},
			&kgo.Record{Offset: 3},
		),
	}}}

	messages, batch, _ := collectMessages(fetches, []string{"orders"}, 2)

	require.Len(t, messages, 2)
	assert.Len(t, batch["orders"][0], 2)
}

func TestListTopics(t *testing.T) {
	if testKafkaContainer == nil {
		t.Skip("Skipping test: Kafka container not available")
	}
	require.NotEmpty(t, testKafkaBrokers, "Kafka brokers should be set by TestMain")

	cfg := getTestConfig()
	// Use a separate client ID to avoid consumer group interactions if not needed
	cfg.KafkaClientID = "test-list-topics-client"
	// Re-create client without consumer group for listing
	clientOpts := []kgo.Opt{
		kgo.SeedBrokers(cfg.KafkaBrokers...),
		kgo.ClientID(cfg.KafkaClientID),
		kgo.WithLogger(kgo.BasicLogger(os.Stderr, kgo.LogLevelWarn, nil)), // Reduce log level for this test
	}
	kgoClient, err := kgo.NewClient(clientOpts...)
	require.NoError(t, err)
	client := &Client{kgoClient: kgoClient}
	defer client.Close()

	ctx := context.Background()

	// Create, then produce — the confluent-local broker does not auto-create
	// on produce (see createTestTopic), and this test predates that helper.
	topicToCreate := "topic-for-listing-test"
	createTestTopic(t, client, topicToCreate)
	err = client.ProduceMessage(ctx, topicToCreate, nil, []byte("dummy message"))
	require.NoError(t, err)
	time.Sleep(2 * time.Second) // Give Kafka time to create/register the topic

	topics, err := client.ListTopics(ctx)
	require.NoError(t, err, "ListTopics should succeed")
	require.NotEmpty(t, topics, "List of topics should not be empty")

	// Check if our created topic is in the list
	found := false
	for _, topic := range topics {
		if topic == topicToCreate {
			found = true
			break
		}
	}
	assert.True(t, found, "Expected to find topic '%s' in the list %v", topicToCreate, topics)
}

// errFetchOf builds a fetch carrying a partition-level error, which is what
// fetches.Errors() walks.
func errFetchOf(topic string, partition int32, err error) kgo.FetchTopic {
	return kgo.FetchTopic{
		Topic:      topic,
		Partitions: []kgo.FetchPartition{{Partition: partition, Err: err}},
	}
}

// TestFirstOwnFetchError_IgnoresUnrequestedTopic is the other half of the
// subscription leak that TestCollectMessages_FiltersTopicsNotRequested covers.
// Dropping the RECORDS of an unrequested topic was not enough: the error scan
// ran first and aborted the whole call, so a single mistyped topic name failed
// every later call in the process — with no way back but a restart, because
// nothing ever unsubscribes.
func TestFirstOwnFetchError_IgnoresUnrequestedTopic(t *testing.T) {
	fetches := kgo.Fetches{{Topics: []kgo.FetchTopic{
		errFetchOf("typo.topic", 0, kerr.TopicAuthorizationFailed),
	}}}

	assert.NoError(t, firstOwnFetchError(context.Background(), fetches, []string{"real.topic"}))
}

// The converse: an error on a topic the caller did ask about is theirs, and
// must arrive intact rather than as an empty batch.
func TestFirstOwnFetchError_ReportsRequestedTopic(t *testing.T) {
	fetches := kgo.Fetches{{Topics: []kgo.FetchTopic{
		errFetchOf("real.topic", 2, kerr.TopicAuthorizationFailed),
	}}}

	err := firstOwnFetchError(context.Background(), fetches, []string{"real.topic"})

	require.Error(t, err)
	assert.Contains(t, err.Error(), "real.topic", "the message must name the topic that failed")
	assert.ErrorIs(t, err, kerr.TopicAuthorizationFailed)
}

// A client-level failure carries no topic, so it can never match the requested
// set. It still has to surface, or a broken connection would read as success.
func TestFirstOwnFetchError_ReportsClientLevelError(t *testing.T) {
	fetches := kgo.Fetches{{Topics: []kgo.FetchTopic{
		errFetchOf("", 0, errors.New("broker transport failure")),
	}}}

	require.Error(t, firstOwnFetchError(context.Background(), fetches, []string{"real.topic"}))
}

// Our own poll bound expiring is how "nothing new" is reported. Treating it as
// a failure would make every scheduled poll of a quiet topic an error.
func TestFirstOwnFetchError_IgnoresOurOwnPollDeadline(t *testing.T) {
	fetches := kgo.Fetches{{Topics: []kgo.FetchTopic{
		errFetchOf("real.topic", 0, context.DeadlineExceeded),
	}}}

	assert.NoError(t, firstOwnFetchError(context.Background(), fetches, []string{"real.topic"}))
}

// TestCommitWhileGroupHasLiveMember reproduces the production topology that
// defeated the memberless commit (2026-08-23): intake runs overlap, so at
// commit time ANOTHER run's consume_messages holds a live group member and the
// coordinator fences the generation -1 commit with UNKNOWN_MEMBER_ID. The
// commit must then land via the transient-member fallback — joining the group
// for real and committing with a granted identity — rather than telling the
// caller to retry into an empty instant that may never come.
func TestCommitWhileGroupHasLiveMember(t *testing.T) {
	if testKafkaContainer == nil {
		t.Skip("Skipping test: Kafka container not available")
	}
	require.NotEmpty(t, testKafkaBrokers, "Kafka brokers should be set by TestMain")

	cfg := getTestConfig()
	cfg.KafkaConsumerGroup = "test-live-member-group"

	consumerProc, err := NewClient(cfg)
	require.NoError(t, err)
	defer consumerProc.Close()
	committerProc, err := NewClient(cfg)
	require.NoError(t, err)
	defer committerProc.Close()

	ctx := context.Background()
	topic := "test-commit-while-live"
	createTestTopic(t, consumerProc, topic)
	require.NoError(t, consumerProc.ProduceMessage(ctx, topic, []byte("k1"), []byte("first")))
	require.NoError(t, consumerProc.ProduceMessage(ctx, topic, []byte("k2"), []byte("second")))
	time.Sleep(2 * time.Second)

	messages, err := consumerProc.ConsumeMessages(ctx, []string{topic}, 1, false)
	require.NoError(t, err)
	require.Len(t, messages, 1)

	// The overlapping run's mid-poll consumer: a real group member that stays
	// joined (heartbeating) across the commit below.
	live, err := kgo.NewClient(
		kgo.SeedBrokers(testKafkaBrokers...),
		kgo.ConsumerGroup(cfg.KafkaConsumerGroup),
		kgo.ConsumeTopics(topic),
		kgo.DisableAutoCommit(),
	)
	require.NoError(t, err)
	defer live.Close()
	joinCtx, joinCancel := context.WithTimeout(ctx, 15*time.Second)
	for {
		pollCtx, pollCancel := context.WithTimeout(joinCtx, 2*time.Second)
		live.PollFetches(pollCtx)
		pollCancel()
		if id, gen := live.GroupMetadata(); id != "" && gen >= 0 {
			break
		}
		require.NoError(t, joinCtx.Err(),
			"the live member must actually join, or this test tests nothing")
	}
	joinCancel()

	// With the group occupied, the memberless form is fenced — the fallback
	// must carry the commit without an error surfacing to the caller.
	result, err := committerProc.CommitOffsets(ctx, []TopicPartitionOffset{{
		Topic:     messages[0].Topic,
		Partition: messages[0].Partition,
		Offset:    messages[0].Offset,
	}})
	require.NoError(t, err, "commit must succeed via the transient-member fallback while the group is occupied")
	require.NotNil(t, result)

	committed := fetchCommittedOffset(t, committerProc, cfg.KafkaConsumerGroup, messages[0].Topic, messages[0].Partition)
	assert.Equal(t, messages[0].Offset+1, committed,
		"the broker must record the commit at consumed offset + 1")
}

// TestCommitResponseErrorClassification pins the fencing set with no broker:
// exactly UNKNOWN_MEMBER_ID, ILLEGAL_GENERATION and REBALANCE_IN_PROGRESS may
// route a commit into the member-join fallback. Widening it would turn
// authorization/validation failures into pointless joins and forced
// rebalances; narrowing it would strand commits under group churn.
func TestCommitResponseErrorClassification(t *testing.T) {
	mk := func(code int16) *kmsg.OffsetCommitResponse {
		r := kmsg.NewPtrOffsetCommitResponse()
		topic := kmsg.NewOffsetCommitResponseTopic()
		topic.Topic = "t"
		p := kmsg.NewOffsetCommitResponseTopicPartition()
		p.Partition = 0
		p.ErrorCode = code
		topic.Partitions = append(topic.Partitions, p)
		r.Topics = append(r.Topics, topic)
		return r
	}

	for _, tc := range []struct {
		name   string
		code   int16
		fenced bool
	}{
		{"unknown member id fences", kerr.UnknownMemberID.Code, true},
		{"illegal generation fences", kerr.IllegalGeneration.Code, true},
		{"rebalance in progress fences", kerr.RebalanceInProgress.Code, true},
		{"authorization failure does NOT fence", kerr.GroupAuthorizationFailed.Code, false},
		{"offset metadata too large does NOT fence", kerr.OffsetMetadataTooLarge.Code, false},
	} {
		err, fenced := commitResponseError(mk(tc.code))
		require.Error(t, err, tc.name)
		assert.Equal(t, tc.fenced, fenced, tc.name)
	}

	err, fenced := commitResponseError(mk(0))
	require.NoError(t, err, "a clean response carries no error")
	assert.False(t, fenced)
}

// TestAutoCommit_RoundTrip pins KAFKA_AUTO_COMMIT=true end to end: a transient
// client's ONLY poll must be committed before it closes (franz-go's safe
// autocommit promotes a poll only on a LATER poll, so relying on Close left
// every batch uncommitted — review 2026-08-24), and NO outstanding batch may
// be published: the ledger gates commit_offsets, which auto-commit mode
// refuses to run, so an entry would deadlock the next consume.
func TestAutoCommit_RoundTrip(t *testing.T) {
	if testKafkaContainer == nil {
		t.Skip("Skipping test: Kafka container not available")
	}
	require.NotEmpty(t, testKafkaBrokers, "Kafka brokers should be set by TestMain")

	cfg := getTestConfig()
	cfg.KafkaConsumerGroup = "test-autocommit-group"
	cfg.KafkaAutoCommit = true

	client, err := NewClient(cfg)
	require.NoError(t, err)
	defer client.Close()

	ctx := context.Background()
	topic := "test-autocommit-roundtrip"
	createTestTopic(t, client, topic)
	require.NoError(t, client.ProduceMessage(ctx, topic, []byte("k1"), []byte("first")))
	require.NoError(t, client.ProduceMessage(ctx, topic, []byte("k2"), []byte("second")))
	time.Sleep(2 * time.Second)

	first, err := client.ConsumeMessages(ctx, []string{topic}, 1, false)
	require.NoError(t, err)
	require.Len(t, first, 1)
	assert.Equal(t, "first", first[0].Value)

	// The poll's offset must be on the broker BEFORE any later poll exists.
	committed := fetchCommittedOffset(t, client, cfg.KafkaConsumerGroup, first[0].Topic, first[0].Partition)
	assert.Equal(t, first[0].Offset+1, committed,
		"auto-commit must commit the transient client's only poll")

	// And the next consume must NOT be refused by a ledger entry.
	second, err := client.ConsumeMessages(ctx, []string{topic}, 1, false)
	require.NoError(t, err, "auto-commit mode must not publish an outstanding batch")
	require.Len(t, second, 1)
	assert.Equal(t, "second", second[0].Value)
	assert.Greater(t, second[0].Offset, first[0].Offset)
}
