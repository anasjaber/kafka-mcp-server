package kafka

import (
	"context"
	"crypto/tls"
	"errors"
	"fmt"
	"log/slog"
	"sort"
	"strings"
	"sync"
	"time"

	"os"

	"github.com/tuannvm/kafka-mcp-server/internal/config"
	"github.com/twmb/franz-go/pkg/kerr"
	"github.com/twmb/franz-go/pkg/kgo"
	"github.com/twmb/franz-go/pkg/kmsg"
	"github.com/twmb/franz-go/pkg/sasl"
	"github.com/twmb/franz-go/pkg/sasl/plain"
	"github.com/twmb/franz-go/pkg/sasl/scram"
)

// Message represents a consumed Kafka message data.
type Message struct {
	Topic     string `json:"topic"`
	Partition int32  `json:"partition"`
	Offset    int64  `json:"offset"`
	// LeaderEpoch is the leader epoch this record was fetched under. Committing
	// it back tells the broker which leader the offset was read from, which is
	// what lets the broker reject a commit whose offset a leader change has
	// truncated away. -1 means unknown.
	LeaderEpoch int32  `json:"leader_epoch"`
	Key         string `json:"key"`
	Value       string `json:"value"`
	Timestamp   int64  `json:"timestamp"` // Unix milliseconds
}

// offsetEpoch pairs a record offset with the leader epoch it was fetched under.
type offsetEpoch struct {
	offset int64
	epoch  int32
}

// outstandingBatch records the offsets ConsumeMessages actually handed to a
// caller: topic -> partition -> offsets, ascending. It is what ties a commit to
// the batch it belongs to.
type outstandingBatch map[string]map[int32][]offsetEpoch

// CommittedOffset describes one partition's commit exactly as it was sent to
// Kafka.
type CommittedOffset struct {
	Topic               string `json:"topic"`
	Partition           int32  `json:"partition"`
	LastProcessedOffset int64  `json:"last_processed_offset"`
	CommittedOffset     int64  `json:"committed_offset"`
	LeaderEpoch         int32  `json:"leader_epoch"`
}

// WithheldOffset describes an offset the caller reported as processed that was
// deliberately NOT committed, and why.
type WithheldOffset struct {
	Topic     string `json:"topic"`
	Partition int32  `json:"partition"`
	Offset    int64  `json:"offset"`
	Reason    string `json:"reason"`
}

// CommitResult reports what CommitOffsets did. It is built from the commits
// that were actually sent, never from the caller's raw input, so it cannot
// report progress that was not made.
type CommitResult struct {
	Committed []CommittedOffset `json:"committed"`
	Withheld  []WithheldOffset  `json:"withheld,omitempty"`
}

// TopicPartitionOffset identifies the offset of the last successfully processed
// message on a topic partition. See Client.CommitOffsets for the "+1" semantics.
type TopicPartitionOffset struct {
	Topic     string `json:"topic"`
	Partition int32  `json:"partition"`
	Offset    int64  `json:"offset"`
}

// TopicMetadata holds detailed information about a topic.
type TopicMetadata struct {
	TopicName    string              `json:"topic_name"`
	Partitions   []PartitionMetadata `json:"partitions"`
	IsInternal   bool                `json:"is_internal"`
	ErrorCode    int16               `json:"error_code,omitempty"` // Include error code if any
	ErrorMessage string              `json:"error_message,omitempty"`
}

// PartitionMetadata holds details about a single partition.
type PartitionMetadata struct {
	PartitionID  int32   `json:"partition_id"`
	Leader       int32   `json:"leader"`
	Replicas     []int32 `json:"replicas"`
	ISR          []int32 `json:"isr"` // In-Sync Replicas
	ErrorCode    int16   `json:"error_code,omitempty"`
	ErrorMessage string  `json:"error_message,omitempty"`
}

// ConsumerGroupInfo holds basic information about a consumer group.
type ConsumerGroupInfo struct {
	GroupID      string `json:"group_id"`
	State        string `json:"state"` // e.g., "Stable", "PreparingRebalance", "Empty"
	ErrorCode    int16  `json:"error_code,omitempty"`
	ErrorMessage string `json:"error_message,omitempty"`
}

// DescribeConsumerGroupResult holds detailed information about a consumer group.
type DescribeConsumerGroupResult struct {
	GroupID      string                `json:"group_id"`
	State        string                `json:"state"`
	ProtocolType string                `json:"protocol_type"`
	Protocol     string                `json:"protocol"`
	Members      []GroupMemberInfo     `json:"members"`
	Offsets      []PartitionOffsetInfo `json:"offsets,omitempty"` // Optional, fetched separately
	// CoordinatorID int32            `json:"coordinator_id"` // Removed, not directly available in DescribeGroupsResponseGroup
	ErrorCode    int16  `json:"error_code,omitempty"`
	ErrorMessage string `json:"error_message,omitempty"`
}

// GroupMemberInfo holds information about a single member within a consumer group.
type GroupMemberInfo struct {
	MemberID   string `json:"member_id"`
	ClientID   string `json:"client_id"`
	ClientHost string `json:"client_host"`
}

// PartitionOffsetInfo holds offset and lag information for a partition assigned to a group.
type PartitionOffsetInfo struct {
	Topic        string `json:"topic"`
	Partition    int32  `json:"partition"`
	CommitOffset int64  `json:"commit_offset"`
	Lag          int64  `json:"lag"` // Calculated: LogEndOffset - CommitOffset
	Metadata     string `json:"metadata,omitempty"`
	ErrorCode    int16  `json:"error_code,omitempty"`
	ErrorMessage string `json:"error_message,omitempty"`
}

// ConfigEntry represents a single configuration key-value pair for a resource.
type ConfigEntry struct {
	Name        string `json:"name"`
	Value       string `json:"value,omitempty"` // Value might be nil if sensitive or default
	IsDefault   bool   `json:"is_default"`
	IsReadOnly  bool   `json:"is_read_only"`
	IsSensitive bool   `json:"is_sensitive"`
	Source      string `json:"source"` // e.g., "DEFAULT_CONFIG", "TOPIC_CONFIG", "BROKER_CONFIG"
	// Synonyms can be included if needed
}

// DescribeConfigsResult holds the configuration entries for a specific resource.
type DescribeConfigsResult struct {
	ResourceType string        `json:"resource_type"`
	ResourceName string        `json:"resource_name"`
	Configs      []ConfigEntry `json:"configs"`
	ErrorCode    int16         `json:"error_code,omitempty"`
	ErrorMessage string        `json:"error_message,omitempty"`
}

// ClusterOverviewResult holds high-level cluster health information.
type ClusterOverviewResult struct {
	ControllerID                   int32   `json:"controller_id"`
	BrokerCount                    int     `json:"broker_count"`
	TopicCount                     int     `json:"topic_count"` // Excluding internal topics
	PartitionCount                 int     `json:"partition_count"`
	UnderReplicatedPartitionsCount int     `json:"under_replicated_partitions_count"`
	OfflinePartitionsCount         int     `json:"offline_partitions_count"`
	OfflineBrokerIDs               []int32 `json:"offline_broker_ids,omitempty"` // Brokers that failed metadata request
	ErrorCode                      int16   `json:"error_code,omitempty"`         // Overall error, e.g., if metadata fails completely
	ErrorMessage                   string  `json:"error_message,omitempty"`
}

// Client wraps the franz-go Kafka client.
type Client struct {
	// kgoClient produces, administers and routes coordinator requests. It
	// NEVER joins the consumer group — consuming happens on a short-lived
	// client per ConsumeMessages call (see there), which is what keeps the
	// group empty between polls so CommitOffsets can commit memberless.
	kgoClient *kgo.Client

	// consumerOpts is everything a transient consumer client needs except the
	// group and topics: brokers, client id, TLS/SASL, auto-commit and reset
	// policy. Captured at construction so ConsumeMessages builds consumers
	// from the SAME configuration the shared client was built from.
	consumerOpts []kgo.Opt
	// groupID is the consumer group every transient consumer joins and every
	// commit is addressed to.
	groupID string
	// autoCommit mirrors KAFKA_AUTO_COMMIT. A transient consumer polls exactly
	// once, and franz-go's safe autocommit only commits a poll once a LATER
	// poll marks it clean — so with autoCommit on, ConsumeMessages must commit
	// its own poll explicitly before the client closes (review 2026-08-24).
	autoCommit bool

	// maxPollWait caps how long a poll waits when the topic has nothing new.
	// Zero means wait for the caller's context, which is the wrong default for
	// a scheduled poller: an empty topic would block until the tool timeout and
	// be reported as a failure instead of "no new messages".
	maxPollWait time.Duration

	// mu guards the outstanding-batch bookkeeping. consume_messages and
	// commit_offsets are independent tool calls over ONE process-wide batch
	// ledger, so without this two callers interleave and each silently advances
	// the other's progress: caller A's commit marks caller B's un-processed
	// messages as done.
	mu sync.Mutex
	// consuming is true while a poll is in flight. The batch that poll will
	// produce is not known until it returns, so this flag - not outstanding -
	// is what stops a second consumer racing in during the poll.
	consuming bool
	// outstanding is the batch most recently returned to a caller and not yet
	// committed or explicitly discarded. It is replaced wholesale and never
	// mutated in place, so a snapshot taken under the lock stays valid once the
	// lock is released.
	outstanding outstandingBatch
}

// beginBatch reserves the consumer for one ConsumeMessages call. It fails
// instead of blocking or queueing: a caller whose batch is still outstanding
// needs to be told, not quietly served a batch whose offsets it can no longer
// commit independently.
func (c *Client) beginBatch(discardOutstanding bool) error {
	c.mu.Lock()
	defer c.mu.Unlock()

	if c.consuming {
		return fmt.Errorf("another consume_messages call is already in flight on this server; wait for it to return, then commit or discard its batch")
	}
	if len(c.outstanding) > 0 && !discardOutstanding {
		return fmt.Errorf("%s. Commit them with commit_offsets first, or pass discard_outstanding=true to abandon that batch and consume anyway", describeBatch(c.outstanding))
	}

	c.outstanding = nil
	c.consuming = true
	return nil
}

// endBatch publishes the batch just handed to the caller and releases the
// reservation. It runs on every ConsumeMessages exit path, including errors,
// or the server would refuse to consume for the rest of its life.
func (c *Client) endBatch(batch outstandingBatch) {
	// planCommit walks each partition's offsets ascending to find the gap, so
	// sort here rather than trusting fetch order to stay ascending forever.
	for _, partitions := range batch {
		for _, offsets := range partitions {
			sort.Slice(offsets, func(i, j int) bool { return offsets[i].offset < offsets[j].offset })
		}
	}

	c.mu.Lock()
	defer c.mu.Unlock()
	c.consuming = false
	c.outstanding = batch
}

// describeBatch renders an outstanding batch for an error message.
func describeBatch(batch outstandingBatch) string {
	total := 0
	topics := make([]string, 0, len(batch))
	for topic := range batch {
		topics = append(topics, topic)
	}
	sort.Strings(topics)

	parts := make([]string, 0, len(batch))
	for _, topic := range topics {
		partitions := make([]int32, 0, len(batch[topic]))
		for partition := range batch[topic] {
			partitions = append(partitions, partition)
		}
		sort.Slice(partitions, func(i, j int) bool { return partitions[i] < partitions[j] })

		for _, partition := range partitions {
			offsets := batch[topic][partition]
			if len(offsets) == 0 {
				continue
			}
			total += len(offsets)
			parts = append(parts, fmt.Sprintf("%s[%d] offsets %d-%d", topic, partition, offsets[0].offset, offsets[len(offsets)-1].offset))
		}
	}

	return fmt.Sprintf("%d message(s) from an earlier consume_messages are still outstanding: %s", total, strings.Join(parts, ", "))
}

// consumerGroup returns the group this client joins, falling back to the client
// ID when no group is configured. LoadConfig applies the same fallback, but a
// Config built in code (tests, embedders) would otherwise carry an empty group
// and silently join the "" group.
func consumerGroup(cfg config.Config) string {
	if cfg.KafkaConsumerGroup != "" {
		return cfg.KafkaConsumerGroup
	}
	return cfg.KafkaClientID
}

// NewClient creates and initializes a new Kafka client based on the provided configuration.
//
// The client it returns does not itself consume: consuming happens on a
// transient group client built per ConsumeMessages call from the same
// options, so no group member outlives a poll (see ConsumeMessages and
// CommitOffsets for why that matters).
func NewClient(cfg config.Config) (*Client, error) {
	opts := []kgo.Opt{
		kgo.SeedBrokers(cfg.KafkaBrokers...),
		kgo.ClientID(cfg.KafkaClientID),
		// Corrected BasicLogger usage: write to os.Stderr
		kgo.WithLogger(kgo.BasicLogger(os.Stderr, kgo.LogLevelInfo, nil)),
	}

	// Options that only mean something on a CONSUMING client. They are kept
	// out of the shared client — which never consumes — and applied to each
	// transient consumer instead.
	consumerOnly := []kgo.Opt{}

	// When auto-commit is off the caller owns commits and must invoke the
	// commit_offsets tool after it has durably processed the messages.
	if !cfg.KafkaAutoCommit {
		consumerOnly = append(consumerOnly, kgo.DisableAutoCommit())
		slog.Info("Kafka auto-commit disabled; offsets must be committed via the commit_offsets tool")
	}

	// Where a group starts on a partition it has no committed offset for. Left
	// alone when unset, so this cannot change what existing deployments do.
	// See config.Config.KafkaConsumeResetOffset for why it is worth being
	// explicit about.
	switch cfg.KafkaConsumeResetOffset {
	case "earliest":
		consumerOnly = append(consumerOnly, kgo.ConsumeResetOffset(kgo.NewOffset().AtStart()))
		slog.Info("Uncommitted partitions will be read from the earliest offset")
	case "latest":
		consumerOnly = append(consumerOnly, kgo.ConsumeResetOffset(kgo.NewOffset().AtEnd()))
		slog.Info("Uncommitted partitions will be read from the latest offset")
	}

	// --- TLS Configuration ---
	if cfg.TLSEnable {
		tlsConfig := &tls.Config{
			InsecureSkipVerify: cfg.TLSInsecureSkipVerify,
			// TODO: Add RootCAs, Certificates if client cert auth is needed
		}
		opts = append(opts, kgo.DialTLSConfig(tlsConfig))
		slog.Info("TLS enabled for Kafka client", "insecureSkipVerify", cfg.TLSInsecureSkipVerify)
	}

	// --- SASL Configuration ---
	var saslMethod sasl.Mechanism
	switch cfg.SASLMechanism {
	case "plain":
		if cfg.SASLUser == "" || cfg.SASLPassword == "" {
			return nil, fmt.Errorf("SASL PLAIN requires KAFKA_SASL_USER and KAFKA_SASL_PASSWORD")
		}
		saslMethod = plain.Auth{
			User: cfg.SASLUser,
			Pass: cfg.SASLPassword,
		}.AsMechanism()
		slog.Info("SASL PLAIN mechanism configured")
	case "scram-sha-256", "scram-sha-512":
		if cfg.SASLUser == "" || cfg.SASLPassword == "" {
			return nil, fmt.Errorf("SASL SCRAM requires KAFKA_SASL_USER and KAFKA_SASL_PASSWORD")
		}
		var scramAuth sasl.Mechanism
		if cfg.SASLMechanism == "scram-sha-256" {
			scramAuth = scram.Auth{
				User: cfg.SASLUser,
				Pass: cfg.SASLPassword,
			}.AsSha256Mechanism()
		} else {
			scramAuth = scram.Auth{
				User: cfg.SASLUser,
				Pass: cfg.SASLPassword,
			}.AsSha512Mechanism()
		}
		saslMethod = scramAuth
		slog.Info("SASL SCRAM mechanism configured", "type", cfg.SASLMechanism)
	case "":
		// SASL disabled, do nothing
		slog.Info("SASL disabled")
	default:
		return nil, fmt.Errorf("unsupported SASL mechanism: %s", cfg.SASLMechanism)
	}

	if saslMethod != nil {
		opts = append(opts, kgo.SASL(saslMethod))
	}

	// --- Create Client ---
	cl, err := kgo.NewClient(opts...)
	if err != nil {
		return nil, fmt.Errorf("failed to create Kafka client: %w", err)
	}

	// Test connectivity on startup (optional, adds delay but catches config errors early)
	if err := cl.Ping(context.Background()); err != nil {
		cl.Close() // Close the client if ping fails
		return nil, fmt.Errorf("failed to ping Kafka brokers: %w", err)
	}
	slog.Info("Successfully pinged Kafka brokers")

	// The transient consumers share the base connection options (brokers,
	// identity, TLS, SASL) plus the consumer-only ones; the group and topics
	// are added per call.
	consumerOpts := append(append([]kgo.Opt{}, opts...), consumerOnly...)

	return &Client{
		kgoClient:    cl,
		consumerOpts: consumerOpts,
		groupID:      consumerGroup(cfg),
		autoCommit:   cfg.KafkaAutoCommit,
		maxPollWait:  cfg.KafkaMaxPollWait(),
	}, nil
}

// ProduceMessage sends a message to the specified Kafka topic.
func (c *Client) ProduceMessage(ctx context.Context, topic string, key, value []byte) error {
	record := &kgo.Record{
		Topic: topic,
		Key:   key,
		Value: value,
	}
	// ProduceSync waits for the record to be acknowledged by Kafka.
	// For higher throughput, consider Produce which is asynchronous.
	err := c.kgoClient.ProduceSync(ctx, record).FirstErr()
	return err // Will be nil if producing was successful
}

// ConsumeMessages polls for messages from the specified topics.
// It returns a slice of consumed messages or an error.
//
// Each call runs its OWN short-lived consumer-group client: join, poll one
// batch, close — and closing leaves the group, so no member outlives the
// call. That is what lets commit_offsets succeed from ANY process: Kafka only
// accepts a memberless commit while the group is empty, and a long-lived
// member here is exactly what broke pooled deployments — the gateway runs
// several server processes for one connection, consume landed on one process
// and commit on another, and the coordinator answered UNKNOWN_MEMBER_ID
// because the consuming process still held its membership. The price is a
// group join per call, which is the right trade for a batch-polling tool.
//
// A fresh client resumes from the group's committed offsets, so an
// uncommitted batch is re-fetched by the next call — at-least-once, exactly
// as before. Records fetched beyond maxMessages are discarded with the
// client and equally re-fetched next time, never silently skipped.
func (c *Client) ConsumeMessages(ctx context.Context, topics []string, maxMessages int, discardOutstanding bool) ([]Message, error) {
	if err := c.beginBatch(discardOutstanding); err != nil {
		return nil, err
	}
	batch := outstandingBatch{}
	// Deferred so every path - including the early error returns below -
	// releases the reservation. The closure reads batch at call time, so error
	// paths publish the empty batch they built.
	defer func() { c.endBatch(batch) }()

	consumerClientOpts := append(append([]kgo.Opt{}, c.consumerOpts...),
		kgo.ConsumerGroup(c.groupID),
		kgo.ConsumeTopics(topics...),
	)
	consumer, err := kgo.NewClient(consumerClientOpts...)
	if err != nil {
		return nil, fmt.Errorf("failed to create consumer client: %w", err)
	}
	// Close leaves the group (and, with KAFKA_AUTO_COMMIT=true, commits what
	// this poll consumed first). See the function comment for why leaving
	// promptly is load-bearing.
	defer consumer.Close()

	slog.InfoContext(ctx, "Polling for messages", "topics", topics, "maxMessages", maxMessages)

	// Poll AT MOST maxMessages records. `PollFetches` is `PollRecords(ctx, 0)`,
	// i.e. unbounded: it drains every buffered record, and the truncation loop
	// below then discards the surplus. Those discarded records are already
	// consumed as far as the client is concerned, so committing the last
	// RETURNED offset would permanently skip every record that was dropped.
	// Fetch 0..99, return 0..9, commit 9, and 10..99 are gone. That defeats
	// at-least-once delivery, which is the entire reason manual commits exist.
	// Bounding the poll keeps the surplus uncommitted on the broker instead,
	// where the next call re-fetches it.
	// Bound how long an EMPTY topic can hold the call. PollRecords blocks until
	// records arrive or ctx ends, so on a drained topic it would block until the
	// caller's own timeout and surface as a failure. That is wrong for the
	// primary use of this tool — a scheduled poller — where "nothing new" is the
	// normal case and must return an empty batch, not an error. On expiry we
	// fall through with whatever was fetched (usually none), which is a
	// legitimate empty result rather than a failure.
	pollCtx := ctx
	if c.maxPollWait > 0 {
		var cancel context.CancelFunc
		pollCtx, cancel = context.WithTimeout(ctx, c.maxPollWait)
		defer cancel()
	}
	fetches := consumer.PollRecords(pollCtx, maxMessages)
	if fetches.IsClientClosed() {
		return nil, fmt.Errorf("kafka client is closed")
	}

	// Fetch errors, minus the two kinds that are not this call's to report —
	// see firstOwnFetchError.
	if err := firstOwnFetchError(ctx, fetches, topics); err != nil {
		return nil, err
	}

	consumedMessages, batch, skipped := collectMessages(fetches, topics, maxMessages)

	slog.InfoContext(ctx, "Finished polling", "messagesConsumed", len(consumedMessages), "recordsFromOtherTopicsSkipped", skipped)

	// Note: Committing offsets is crucial for consumer groups.
	// With KAFKA_AUTO_COMMIT=false (the DEFAULT) nothing is committed here: the
	// caller must process the messages and then call CommitOffsets, which is
	// what makes at-least-once delivery possible.
	//
	// With KAFKA_AUTO_COMMIT=true the commit is EXPLICIT and synchronous:
	// franz-go's safe autocommit only commits a poll once a later poll marks
	// it clean, and this client never polls again — relying on Close would
	// leave every batch uncommitted and redelivered (review 2026-08-24).
	//
	// Auto-commit mode also publishes NO outstanding batch, on either
	// outcome. The ledger exists to gate the manual commit_offsets tool,
	// which auto-commit mode refuses to run — an entry here would refuse the
	// NEXT consume while pointing at a tool that cannot clear it, a deadlock
	// only discard_outstanding could break (second-eye review 2026-08-24).
	// On success nothing is owed; on failure nothing was committed, so the
	// messages redeliver on the next poll, which must not be blocked.
	if c.autoCommit {
		batch = outstandingBatch{}
		if len(consumedMessages) > 0 {
			if err := consumer.CommitUncommittedOffsets(ctx); err != nil {
				// Precise, not promissory: a commit can partially succeed per
				// partition or fail with the outcome unknown — whatever was NOT
				// committed redelivers; whatever was is gone (at-most-once is
				// the price of auto-commit mode).
				return nil, fmt.Errorf("auto-commit of this poll's offsets failed (uncommitted messages will redeliver): %w", err)
			}
		}
	}

	return consumedMessages, nil
}

// firstOwnFetchError returns the first fetch error that belongs to THIS call,
// or nil if there is none.
//
// Two classes of error are deliberately not ours:
//
// Our own poll bound expiring is not an error at all - it is how "the topic is
// empty" is reported. A deadline on the CALLER's context still surfaces,
// because then pollCtx and ctx expire together and ctx.Err() is set too.
//
// Neither is an error on a topic this call did not ask for. Each call now
// subscribes a fresh client to exactly its own topics, so this cannot occur
// any more — the filter survives as a cheap guard, because when it DID occur
// (subscriptions used to accumulate process-wide) one mistyped topic poisoned
// every later call in the process. A blank topic marks a client-level error
// rather than a per-topic one, so that always belongs to the caller.
func firstOwnFetchError(ctx context.Context, fetches kgo.Fetches, topics []string) error {
	requested := make(map[string]struct{}, len(topics))
	for _, t := range topics {
		requested[t] = struct{}{}
	}
	for _, e := range fetches.Errors() {
		if errors.Is(e.Err, context.DeadlineExceeded) && ctx.Err() == nil {
			continue
		}
		if _, ok := requested[e.Topic]; !ok && e.Topic != "" {
			slog.WarnContext(ctx, "Ignoring a fetch error on a topic this call did not request",
				"topic", e.Topic, "partition", e.Partition, "error", e.Err)
			continue
		}
		return fmt.Errorf("fetch error on topic %q (partition %d): %w", e.Topic, e.Partition, e.Err)
	}
	return nil
}

// collectMessages turns a fetch into the messages to return plus the record of
// what was handed out, and reports how many records it skipped.
//
// It returns only records for the topics THIS call asked for. With one fresh
// client per call subscribed to exactly its own topics, a foreign record can
// no longer arrive — but when subscriptions accumulated process-wide,
// consume_messages(["B"]) answered with topic A's records and the caller went
// on to commit offsets for a topic it never asked about. The filter stays as
// the cheap guard that made that impossible.
func collectMessages(fetches kgo.Fetches, topics []string, maxMessages int) ([]Message, outstandingBatch, int) {
	wanted := make(map[string]struct{}, len(topics))
	for _, topic := range topics {
		wanted[topic] = struct{}{}
	}

	messages := make([]Message, 0, maxMessages)
	batch := outstandingBatch{}
	skipped := 0

	iter := fetches.RecordIter()
	for !iter.Done() && len(messages) < maxMessages {
		rec := iter.Next()

		if _, ok := wanted[rec.Topic]; !ok {
			skipped++
			continue
		}

		messages = append(messages, Message{
			Topic:       rec.Topic,
			Partition:   rec.Partition,
			Offset:      rec.Offset,
			LeaderEpoch: rec.LeaderEpoch,
			Key:         string(rec.Key),
			Value:       string(rec.Value),
			Timestamp:   rec.Timestamp.UnixMilli(),
		})

		// Record what was handed out, so a later commit can be checked against
		// it - both for gaps and for the leader epoch to commit.
		if batch[rec.Topic] == nil {
			batch[rec.Topic] = make(map[int32][]offsetEpoch)
		}
		batch[rec.Topic][rec.Partition] = append(batch[rec.Topic][rec.Partition], offsetEpoch{offset: rec.Offset, epoch: rec.LeaderEpoch})
	}

	return messages, batch, skipped
}

// planCommit decides what may actually be committed, given the batch that was
// handed out and the offsets the caller reports as processed. It returns the
// map kgo expects plus a truthful account of both halves.
//
// Two rules:
//
//  1. A Kafka committed offset is the NEXT offset to read, not the last one
//     read, so the offset committed is the processed one plus 1. Committing it
//     verbatim would replay that record forever.
//
//  2. Per partition it commits the highest offset whose predecessors IN THE
//     BATCH were all processed too - not the numerically highest. Process 40
//     and 42 while 41 fails, and committing 43 marks 41 done forever although
//     nothing ever processed it. Everything at or above the first gap is
//     withheld and reported, so the caller learns its progress stopped at 40
//     instead of believing it reached 42.
//
// With no batch to check against (a restart, or a caller committing offsets it
// obtained elsewhere) there is nothing to detect a gap with, so the old
// highest-wins behaviour stands, with epoch -1 for "unknown".
func planCommit(outstanding outstandingBatch, offsets []TopicPartitionOffset) (map[string]map[int32]kgo.EpochOffset, *CommitResult) {
	type topicPartition struct {
		topic     string
		partition int32
	}

	// Group the request per partition, deduplicating repeated offsets.
	processed := make(map[topicPartition]map[int64]bool, len(offsets))
	order := make([]topicPartition, 0, len(offsets))
	for _, o := range offsets {
		key := topicPartition{o.Topic, o.Partition}
		if processed[key] == nil {
			processed[key] = make(map[int64]bool)
			order = append(order, key)
		}
		processed[key][o.Offset] = true
	}

	commits := make(map[string]map[int32]kgo.EpochOffset, len(order))
	result := &CommitResult{}

	addCommit := func(key topicPartition, oe offsetEpoch) {
		if commits[key.topic] == nil {
			commits[key.topic] = make(map[int32]kgo.EpochOffset)
		}
		commits[key.topic][key.partition] = kgo.EpochOffset{Epoch: oe.epoch, Offset: oe.offset + 1}
		result.Committed = append(result.Committed, CommittedOffset{
			Topic:               key.topic,
			Partition:           key.partition,
			LastProcessedOffset: oe.offset,
			CommittedOffset:     oe.offset + 1,
			LeaderEpoch:         oe.epoch,
		})
	}

	for _, key := range order {
		reported := processed[key]
		batch := outstanding[key.topic][key.partition]

		if len(batch) == 0 {
			// Nothing to check contiguity or the leader epoch against.
			highest := int64(-1)
			for offset := range reported {
				if offset > highest {
					highest = offset
				}
			}
			addCommit(key, offsetEpoch{offset: highest, epoch: -1})
			continue
		}

		// Walk the batch in order and stop at the first offset the caller did
		// not report; that gap is the commit ceiling.
		var highest offsetEpoch
		committed := false
		gap := int64(-1)
		for _, oe := range batch {
			if !reported[oe.offset] {
				gap = oe.offset
				break
			}
			highest = oe
			committed = true
		}
		if committed {
			addCommit(key, highest)
		}

		for offset := range reported {
			if committed && offset <= highest.offset {
				continue
			}
			reason := "not part of the outstanding batch returned by consume_messages, so it cannot be tied to this batch's progress"
			if gap >= 0 {
				reason = fmt.Sprintf("offset %d of this batch was not reported as processed; committing past it would permanently skip it", gap)
			}
			result.Withheld = append(result.Withheld, WithheldOffset{
				Topic:     key.topic,
				Partition: key.partition,
				Offset:    offset,
				Reason:    reason,
			})
		}
	}

	// Map iteration is randomised, so sort for a stable, diffable response.
	sort.Slice(result.Committed, func(i, j int) bool {
		if result.Committed[i].Topic != result.Committed[j].Topic {
			return result.Committed[i].Topic < result.Committed[j].Topic
		}
		return result.Committed[i].Partition < result.Committed[j].Partition
	})
	sort.Slice(result.Withheld, func(i, j int) bool {
		if result.Withheld[i].Topic != result.Withheld[j].Topic {
			return result.Withheld[i].Topic < result.Withheld[j].Topic
		}
		if result.Withheld[i].Partition != result.Withheld[j].Partition {
			return result.Withheld[i].Partition < result.Withheld[j].Partition
		}
		return result.Withheld[i].Offset < result.Withheld[j].Offset
	})

	return commits, result
}

// CommitOffsets synchronously commits the given offsets for the client's
// consumer group. Each supplied offset is the offset of the LAST message the
// caller successfully processed; the committed offset is that value plus one.
//
// The returned CommitResult reports what was sent to Kafka and what was held
// back; see planCommit. A successful commit clears the outstanding batch,
// which is what releases consume_messages to fetch the next one.
//
// KNOWN LIMITS of the gap ledger (review 2026-08-24): it is process-local —
// a commit landing on a different pooled process than its consume has no
// batch to check against — and any successful commit clears the whole
// ledger, partial commits included. Both are safe under this server's tool
// contract (ONE commit, of exactly the offsets one consume returned, after
// the whole batch was processed) and unsafe outside it; a shared or
// generation-tagged ledger is the upgrade path if that contract loosens.
func (c *Client) CommitOffsets(ctx context.Context, offsets []TopicPartitionOffset) (*CommitResult, error) {
	if len(offsets) == 0 {
		return nil, fmt.Errorf("no offsets provided to commit")
	}

	c.mu.Lock()
	// Safe to use after unlocking: outstanding is replaced, never mutated.
	outstanding := c.outstanding
	c.mu.Unlock()

	commits, result := planCommit(outstanding, offsets)
	if len(commits) == 0 {
		// Every reported offset sat above a gap. Nothing goes to Kafka, and the
		// batch stays outstanding: the caller still owes a commit, or an
		// explicit discard_outstanding.
		return result, nil
	}

	// The commit is first addressed to the group WITHOUT a member identity —
	// the generation stays at its default -1 and the member id empty — which
	// is the form Kafka accepts while the group is EMPTY. Consumers here are
	// transient (see ConsumeMessages), so the group is usually empty between
	// polls and this succeeds no matter which process the call lands on.
	// Committing through a live group session instead is what broke pooled
	// deployments: consume on process A, commit on process B, and B had no
	// member, so the coordinator answered UNKNOWN_MEMBER_ID.
	req := buildOffsetCommitRequest(c.groupID, commits)
	resp, err := req.RequestWith(ctx, c.kgoClient)
	if err != nil {
		return nil, fmt.Errorf("commit failed: %w", err)
	}
	if respErr, fenced := commitResponseError(resp); respErr != nil {
		if !fenced {
			return nil, respErr
		}
		// The memberless form met the one rejection it can meet: the group has
		// a live member right now (another process's consume_messages is
		// mid-poll), and Kafka fences generation -1 commits from non-empty
		// groups. Under a schedule whose runs overlap there may never be an
		// empty instant to retry into — observed in production 2026-08-23,
		// where every intake commit collided with the next run's poll and the
		// group's offsets never advanced. So join for real and commit as a
		// member of the current generation, which the coordinator always
		// accepts.
		slog.InfoContext(ctx,
			"Memberless commit fenced by a live group member; committing via a transient member",
			"group", c.groupID, "cause", respErr.Error())
		if memberErr := c.commitAsMember(ctx, commits); memberErr != nil {
			return nil, fmt.Errorf(
				"%w — group %q had an active consumer, and the transient-member fallback then failed: %w",
				respErr, c.groupID, memberErr)
		}
	}

	c.mu.Lock()
	c.outstanding = nil
	c.mu.Unlock()

	return result, nil
}

// memberJoinTimeout bounds how long commitAsMember waits for the coordinator
// to admit its short-lived member. Rebalances with the live consumers this
// fallback exists for complete in single-digit seconds; an unreachable
// coordinator must fail the tool call, not hang it.
const memberJoinTimeout = 30 * time.Second

// buildOffsetCommitRequest addresses the planned commits to the group. The
// zero identity it leaves in place (empty member id, generation -1) is the
// memberless form; commitAsMember overwrites both before sending.
func buildOffsetCommitRequest(group string, commits map[string]map[int32]kgo.EpochOffset) *kmsg.OffsetCommitRequest {
	req := kmsg.NewPtrOffsetCommitRequest()
	req.Group = group
	for topic, partitions := range commits {
		reqTopic := kmsg.NewOffsetCommitRequestTopic()
		reqTopic.Topic = topic
		for partition, oe := range partitions {
			reqPartition := kmsg.NewOffsetCommitRequestTopicPartition()
			reqPartition.Partition = partition
			reqPartition.Offset = oe.Offset
			reqPartition.LeaderEpoch = oe.Epoch
			reqTopic.Partitions = append(reqTopic.Partitions, reqPartition)
		}
		req.Topics = append(req.Topics, reqTopic)
	}
	return req
}

// commitResponseError returns the first per-partition error in the response,
// and whether that error is the coordinator fencing a stale/absent identity —
// the rejection a memberless commit meets whenever the group has a live
// member.
func commitResponseError(resp *kmsg.OffsetCommitResponse) (error, bool) {
	for _, topic := range resp.Topics {
		for _, partition := range topic.Partitions {
			if err := kerr.ErrorForCode(partition.ErrorCode); err != nil {
				fenced := errors.Is(err, kerr.UnknownMemberID) ||
					errors.Is(err, kerr.IllegalGeneration) ||
					errors.Is(err, kerr.RebalanceInProgress)
				return fmt.Errorf("commit failed for topic %q partition %d: %w",
					topic.Topic, partition.Partition, err), fenced
			}
		}
	}
	return nil, false
}

// commitAsMember commits through a short-lived group MEMBER, for the moment a
// memberless commit cannot land. Joining is always permitted, and a member of
// the CURRENT generation may commit any partition of its subscribed topics —
// assignment is a client-side convention, not a coordinator rule. The member
// subscribes to exactly the topics being committed, polls until the join
// completes, commits with its granted identity, and leaves, handing any
// partitions it briefly held straight back. The join does force a rebalance
// on the live consumers it coexists with; their in-flight fetches stay
// uncommitted either way, so at-least-once delivery is unaffected.
//
// The commit RETRIES on fencing within the same bound: GroupMetadata
// publishes an identity at JoinGroup, before SyncGroup settles, and any
// join/leave re-fences a snapshotted generation — a single-shot commit would
// fail through the very fallback that exists for group churn (review
// 2026-08-24, three independent lanes agreed). The next poll round re-enters
// the rebalance and refreshes the identity.
func (c *Client) commitAsMember(ctx context.Context, commits map[string]map[int32]kgo.EpochOffset) error {
	topics := make([]string, 0, len(commits))
	for topic := range commits {
		topics = append(topics, topic)
	}
	// DisableAutoCommit unconditionally — NOT inherited from consumerOpts,
	// which omit it when KAFKA_AUTO_COMMIT=true. Whatever this member happens
	// to fetch while joined must stay uncommitted: its only job is the
	// explicit commit below, and an auto-commit here could advance the group
	// past messages nobody processed.
	opts := append(append([]kgo.Opt{}, c.consumerOpts...),
		kgo.ConsumerGroup(c.groupID),
		kgo.ConsumeTopics(topics...),
		kgo.DisableAutoCommit(),
	)
	member, err := kgo.NewClient(opts...)
	if err != nil {
		return fmt.Errorf("creating the member client: %w", err)
	}
	// The goodbye is BOUNDED: Close alone can block on a gone coordinator,
	// and by this point the commit may already be durable — the caller must
	// get its answer regardless of how the leave goes. Close runs OFF the
	// caller's path: after a timed-out leave it can block on the same dead
	// coordinator with the client's own unbounded context (codex review
	// 2026-08-24); the goroutine frees the resources whenever that resolves.
	defer func() {
		leaveCtx, leaveCancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer leaveCancel()
		_ = member.LeaveGroupContext(leaveCtx)
		go member.Close()
	}()

	joinCtx, cancel := context.WithTimeout(ctx, memberJoinTimeout)
	defer cancel()
	// The last real failure seen — a fenced commit response, or a fetch error
	// like an authorization refusal — reported alongside the deadline so a
	// timeout is diagnosable instead of generic.
	var lastErr error
	for {
		if joinCtx.Err() != nil {
			if lastErr != nil {
				return fmt.Errorf("committing as a member of group %q did not settle within %s: %w (last error: %v)",
					c.groupID, memberJoinTimeout, joinCtx.Err(), lastErr)
			}
			return fmt.Errorf("joining group %q for the commit did not complete within %s: %w",
				c.groupID, memberJoinTimeout, joinCtx.Err())
		}
		// Poll in short rounds: the join completes on a poll, a rebalance is
		// re-entered by a poll, and a single long poll would sit blocked on an
		// EMPTY topic long after either finished. Fetched records are discarded
		// uncommitted — the next real consumer re-fetches them.
		pollCtx, pollCancel := context.WithTimeout(joinCtx, 2*time.Second)
		fetches := member.PollFetches(pollCtx)
		pollCancel()
		// Real fetch errors (authorization, unknown topic) must not masquerade
		// as a join timeout; our own short round expiring is the normal
		// empty-topic case.
		fetches.EachError(func(t string, p int32, err error) {
			if !errors.Is(err, context.DeadlineExceeded) && !errors.Is(err, context.Canceled) {
				lastErr = fmt.Errorf("fetch error on topic %q partition %d: %w", t, p, err)
			}
		})

		memberID, generation := member.GroupMetadata()
		if memberID == "" || generation < 0 {
			continue // not joined yet — the next round re-polls
		}

		req := buildOffsetCommitRequest(c.groupID, commits)
		req.MemberID = memberID
		req.Generation = generation
		// joinCtx, not the caller's ctx: a request started near the deadline
		// must not stretch the advertised bound with the client's own retry
		// window (codex review 2026-08-24).
		resp, err := req.RequestWith(joinCtx, member)
		if err != nil {
			return fmt.Errorf("member commit failed: %w", err)
		}
		respErr, fenced := commitResponseError(resp)
		if respErr == nil {
			return nil
		}
		if !fenced {
			return respErr
		}
		// Fenced as a member: the group rebalanced between the metadata
		// snapshot and the request. Pause before retrying — with records
		// buffered, PollFetches returns immediately, and it is franz-go's
		// BACKGROUND group manager that completes the rejoin; an unpaced loop
		// would burn the whole bound re-sending the same stale identity
		// (codex review 2026-08-24).
		lastErr = respErr
		select {
		case <-joinCtx.Done():
		case <-time.After(500 * time.Millisecond):
		}
	}
}

// ListTopics retrieves a list of topic names from the Kafka cluster.
func (c *Client) ListTopics(ctx context.Context) ([]string, error) {
	// Use kmsg.NewMetadataRequest() to create the request struct
	req := kmsg.NewMetadataRequest()
	req.Topics = nil // Request metadata for all topics

	// RequestSharded returns *kgo.ShardedRequestPromise
	// We need to await its result.
	shardedResp := c.kgoClient.RequestSharded(ctx, &req)

	topicSet := make(map[string]struct{}) // Use map for deduplication

	// Iterate through responses from each broker shard
	// The response type in the shard is *kmsg.MetadataResponse
	for _, shard := range shardedResp {
		if shard.Err != nil {
			// Get broker ID from shard metadata if available
			brokerID := shard.Meta.NodeID // Access NodeID directly
			return nil, fmt.Errorf("metadata request failed for broker %d: %w", brokerID, shard.Err)
		}

		// Cast the response to the correct type
		resp, ok := shard.Resp.(*kmsg.MetadataResponse)
		if !ok {
			// This shouldn't happen if the request was kmsg.MetadataRequest
			return nil, fmt.Errorf("unexpected response type for metadata request from broker %d", shard.Meta.NodeID)
		}

		// Process topics from this broker's response
		for _, topic := range resp.Topics {
			if topic.ErrorCode != 0 {
				// Log topic-specific errors using kerr
				errMsg := kerr.ErrorForCode(topic.ErrorCode)
				// Dereference topic name pointer for logging, handle nil case
				topicName := "unknown"
				if topic.Topic != nil {
					topicName = *topic.Topic
				}
				slog.WarnContext(ctx, "Error fetching metadata for topic", "topic", topicName, "broker", shard.Meta.NodeID, "error_code", topic.ErrorCode, "error", errMsg.Error())
				continue // Skip topics with errors
			}
			// Dereference topic name pointer for map key, ensure not nil
			if topic.Topic != nil {
				// Ignore internal topics if desired (e.g., __consumer_offsets)
				// if strings.HasPrefix(*topic.Topic, "__") { continue }
				topicSet[*topic.Topic] = struct{}{}
			}
		}
	}

	topics := make([]string, 0, len(topicSet))
	for topic := range topicSet {
		topics = append(topics, topic)
	}

	return topics, nil
}

// ListBrokers retrieves a list of broker addresses from the Kafka cluster.
func (c *Client) ListBrokers(ctx context.Context) ([]string, error) {
	// Use kmsg.NewMetadataRequest() to create the request struct
	req := kmsg.NewMetadataRequest()
	req.Topics = nil // Request metadata for all topics, which includes broker info

	// RequestSharded returns *kgo.ShardedRequestPromise
	// We need to await its result.
	shardedResp := c.kgoClient.RequestSharded(ctx, &req)

	brokerSet := make(map[string]struct{}) // Use map for deduplication
	var firstError error

	// Iterate through responses from each broker shard
	for _, shard := range shardedResp {
		if shard.Err != nil {
			brokerID := shard.Meta.NodeID
			slog.ErrorContext(ctx, "Metadata request shard error for brokers", "broker", brokerID, "error", shard.Err)
			if firstError == nil {
				firstError = fmt.Errorf("metadata request failed for broker %d: %w", brokerID, shard.Err)
			}
			continue // Try other brokers if possible
		}

		// Cast the response to the correct type
		resp, ok := shard.Resp.(*kmsg.MetadataResponse)
		if !ok {
			slog.ErrorContext(ctx, "Unexpected response type for metadata request", "broker", shard.Meta.NodeID)
			if firstError == nil {
				firstError = fmt.Errorf("unexpected metadata response type from broker %d", shard.Meta.NodeID)
			}
			continue
		}

		// Process brokers from this response
		for _, broker := range resp.Brokers {
			brokerAddr := fmt.Sprintf("%s:%d", broker.Host, broker.Port)
			brokerSet[brokerAddr] = struct{}{}
		}
		// Since broker list is cluster-wide, we likely only need one successful response.
		// If we got brokers, we can stop processing shards.
		if len(brokerSet) > 0 {
			break
		}
	}

	if len(brokerSet) > 0 {
		brokers := make([]string, 0, len(brokerSet))
		for broker := range brokerSet {
			brokers = append(brokers, broker)
		}
		return brokers, nil
	}

	// If loop finished and brokerSet is empty, return the first error or a generic one
	if firstError != nil {
		return nil, firstError
	}

	return nil, fmt.Errorf("failed to retrieve broker list from any broker")
}

// DescribeTopic retrieves detailed metadata for a specific topic.
func (c *Client) DescribeTopic(ctx context.Context, topicName string) (*TopicMetadata, error) {
	req := kmsg.NewMetadataRequest()
	topicReq := kmsg.NewMetadataRequestTopic()
	topicReq.Topic = kmsg.StringPtr(topicName)
	req.Topics = append(req.Topics, topicReq)
	req.AllowAutoTopicCreation = false // Don't create if it doesn't exist

	shardedResp := c.kgoClient.RequestSharded(ctx, &req)

	var finalMetadata *TopicMetadata
	var firstError error

	for _, shard := range shardedResp {
		if shard.Err != nil {
			slog.ErrorContext(ctx, "Metadata request shard error", "broker", shard.Meta.NodeID, "error", shard.Err)
			if firstError == nil {
				firstError = fmt.Errorf("metadata request failed for broker %d: %w", shard.Meta.NodeID, shard.Err)
			}
			continue // Try other brokers if possible
		}

		resp, ok := shard.Resp.(*kmsg.MetadataResponse)
		if !ok {
			slog.ErrorContext(ctx, "Unexpected response type for metadata request", "broker", shard.Meta.NodeID)
			if firstError == nil {
				firstError = fmt.Errorf("unexpected metadata response type from broker %d", shard.Meta.NodeID)
			}
			continue
		}

		// Find the requested topic in the response
		for _, topic := range resp.Topics {
			if topic.Topic != nil && *topic.Topic == topicName {
				meta := &TopicMetadata{
					TopicName:  topicName,
					IsInternal: topic.IsInternal,
					ErrorCode:  topic.ErrorCode,
				}
				if topic.ErrorCode != 0 {
					errMsg := kerr.ErrorForCode(topic.ErrorCode)
					meta.ErrorMessage = errMsg.Error()
					// If we get a topic-level error, return it immediately
					return meta, fmt.Errorf("error describing topic '%s': %w", topicName, errMsg)
				}

				meta.Partitions = make([]PartitionMetadata, 0, len(topic.Partitions))
				for _, p := range topic.Partitions {
					pMeta := PartitionMetadata{
						PartitionID: p.Partition,
						Leader:      p.Leader,
						Replicas:    p.Replicas,
						ISR:         p.ISR,
						ErrorCode:   p.ErrorCode,
					}
					if p.ErrorCode != 0 {
						pErrMsg := kerr.ErrorForCode(p.ErrorCode)
						pMeta.ErrorMessage = pErrMsg.Error()
						slog.WarnContext(ctx, "Error describing partition", "topic", topicName, "partition", p.Partition, "error", pErrMsg)
					}
					meta.Partitions = append(meta.Partitions, pMeta)
				}
				finalMetadata = meta
				// Found the topic, no need to check other shards for this topic's data
				goto foundTopic
			}
		}
	}

foundTopic:
	if finalMetadata != nil {
		return finalMetadata, nil
	}

	// If loop finished and finalMetadata is still nil, the topic wasn't found or there was an error
	if firstError != nil {
		return nil, firstError // Return the first broker communication error encountered
	}

	// If no communication errors but topic not found, return a specific error
	return nil, fmt.Errorf("topic '%s' not found in metadata response", topicName)
}

// ListConsumerGroups retrieves a list of consumer groups known by the cluster.
func (c *Client) ListConsumerGroups(ctx context.Context) ([]ConsumerGroupInfo, error) {
	req := kmsg.NewListGroupsRequest()
	// Requesting groups in all states
	// req.StatesFilter = []string{"Stable", "PreparingRebalance", "CompletingRebalance", "Dead", "Empty"}

	// RequestSharded sends the request to all brokers and aggregates results.
	// For ListGroups, it's often sufficient to ask one broker (usually the coordinator),
	// but RequestSharded handles finding a suitable broker.
	shardedResp := c.kgoClient.RequestSharded(ctx, &req)

	var allGroups []ConsumerGroupInfo
	var firstError error
	processedGroups := make(map[string]struct{}) // Deduplicate groups listed by multiple brokers

	for _, shard := range shardedResp {
		if shard.Err != nil {
			slog.ErrorContext(ctx, "ListGroups request shard error", "broker", shard.Meta.NodeID, "error", shard.Err)
			if firstError == nil {
				firstError = fmt.Errorf("list groups request failed for broker %d: %w", shard.Meta.NodeID, shard.Err)
			}
			continue // Try other brokers
		}

		resp, ok := shard.Resp.(*kmsg.ListGroupsResponse)
		if !ok {
			slog.ErrorContext(ctx, "Unexpected response type for ListGroups request", "broker", shard.Meta.NodeID)
			if firstError == nil {
				firstError = fmt.Errorf("unexpected list groups response type from broker %d", shard.Meta.NodeID)
			}
			continue
		}

		if resp.ErrorCode != 0 {
			errMsg := kerr.ErrorForCode(resp.ErrorCode)
			slog.ErrorContext(ctx, "ListGroups request failed with error code", "broker", shard.Meta.NodeID, "error_code", resp.ErrorCode, "error", errMsg)
			if firstError == nil {
				firstError = fmt.Errorf("list groups request failed on broker %d: %w", shard.Meta.NodeID, errMsg)
			}
			continue // Potentially try other brokers if it's a transient error
		}

		for _, group := range resp.Groups {
			if _, exists := processedGroups[group.Group]; !exists {
				allGroups = append(allGroups, ConsumerGroupInfo{
					GroupID: group.Group,
					State:   group.GroupState, // Use GroupState field (added in v11)
					// Note: ListGroupsResponse itself doesn't have per-group error codes
				})
				processedGroups[group.Group] = struct{}{}
			}
		}
	}

	// If we collected groups, return them even if some brokers failed
	if len(allGroups) > 0 {
		return allGroups, nil
	}

	// If no groups were collected, return the first error encountered
	if firstError != nil {
		return nil, firstError
	}

	// No errors, but no groups found
	return []ConsumerGroupInfo{}, nil
}

// DescribeConsumerGroup retrieves detailed information about a specific consumer group,
// including members and optionally their committed offsets and lag.
func (c *Client) DescribeConsumerGroup(ctx context.Context, groupID string, includeOffsets bool) (*DescribeConsumerGroupResult, error) {
	// 1. Describe the Group to get state, protocol, members
	descReq := kmsg.NewDescribeGroupsRequest()
	descReq.Groups = []string{groupID}
	descReq.IncludeAuthorizedOperations = false

	// DescribeGroups needs to be sent to the group coordinator.
	// kgo.Client handles finding the coordinator automatically.
	resp, err := c.kgoClient.Request(ctx, &descReq)
	if err != nil {
		return nil, fmt.Errorf("DescribeGroups request failed for group '%s': %w", groupID, err)
	}

	descResp, ok := resp.(*kmsg.DescribeGroupsResponse)
	if !ok {
		return nil, fmt.Errorf("unexpected response type for DescribeGroups request for group '%s'", groupID)
	}

	if len(descResp.Groups) != 1 {
		// Check if the group just doesn't exist (common case)
		if len(descResp.Groups) == 0 {
			return nil, fmt.Errorf("consumer group '%s' not found or not described", groupID)
		}
		return nil, fmt.Errorf("expected exactly one group in DescribeGroups response for group '%s', got %d", groupID, len(descResp.Groups))
	}

	group := descResp.Groups[0]
	result := &DescribeConsumerGroupResult{
		GroupID:      group.Group,
		State:        group.State,
		ProtocolType: group.ProtocolType,
		Protocol:     group.Protocol,
		// CoordinatorID: group.Coordinator, // Field removed
		ErrorCode: group.ErrorCode,
	}

	if group.ErrorCode != 0 {
		errMsg := kerr.ErrorForCode(group.ErrorCode)
		result.ErrorMessage = errMsg.Error()
		// Return partial result with error if group description failed
		return result, fmt.Errorf("error describing group '%s': %w", groupID, errMsg)
	}

	result.Members = make([]GroupMemberInfo, 0, len(group.Members))
	for _, member := range group.Members {
		result.Members = append(result.Members, GroupMemberInfo{
			MemberID:   member.MemberID,
			ClientID:   member.ClientID,
			ClientHost: member.ClientHost,
		})
	}

	// 2. Optionally Fetch Offsets and Calculate Lag
	if includeOffsets {
		offsets, err := c.fetchGroupOffsetsAndLag(ctx, groupID)
		if err != nil {
			// Log the error but return the group description info anyway
			slog.ErrorContext(ctx, "Failed to fetch offsets/lag for group", "group", groupID, "error", err)
			// Append warning to error message if it exists
			warningMsg := fmt.Sprintf("(Warning: Failed to fetch offsets: %v)", err)
			if result.ErrorMessage != "" {
				result.ErrorMessage = result.ErrorMessage + " " + warningMsg
			} else {
				result.ErrorMessage = warningMsg
			}
		} else {
			result.Offsets = offsets
		}
	}

	return result, nil
}

// fetchGroupOffsetsAndLag is a helper to get committed offsets and calculate lag.
func (c *Client) fetchGroupOffsetsAndLag(ctx context.Context, groupID string) ([]PartitionOffsetInfo, error) {
	// 1. Fetch committed offsets
	offsetReq := kmsg.NewOffsetFetchRequest()
	offsetReq.Group = groupID
	offsetReq.Topics = nil // Request all topics/partitions for the group

	// OffsetFetch also needs to go to the coordinator.
	offsetRespGeneric, err := c.kgoClient.Request(ctx, &offsetReq)
	if err != nil {
		return nil, fmt.Errorf("OffsetFetch request failed: %w", err)
	}
	offsetResp, ok := offsetRespGeneric.(*kmsg.OffsetFetchResponse)
	if !ok {
		return nil, fmt.Errorf("unexpected response type for OffsetFetch request")
	}
	if offsetResp.ErrorCode != 0 {
		errMsg := kerr.ErrorForCode(offsetResp.ErrorCode)
		// Handle group-level errors like coordinator loading or not coordinator
		return nil, fmt.Errorf("OffsetFetch request failed for group '%s' with error code %d: %w", groupID, offsetResp.ErrorCode, errMsg)
	}

	if len(offsetResp.Topics) == 0 {
		return []PartitionOffsetInfo{}, nil // No offsets committed or group is inactive/empty
	}

	// 2. Prepare to fetch Log End Offsets (LEOs) to calculate lag
	leoReqTopics := make(map[string]*kmsg.ListOffsetsRequestTopic)  // topic -> request topic struct
	partitionMap := make(map[string]map[int32]*PartitionOffsetInfo) // topic -> partition -> info

	for _, topic := range offsetResp.Topics {
		if _, exists := partitionMap[topic.Topic]; !exists {
			partitionMap[topic.Topic] = make(map[int32]*PartitionOffsetInfo)
		}
		var reqTopic *kmsg.ListOffsetsRequestTopic
		if rt, exists := leoReqTopics[topic.Topic]; !exists {
			// Correctly create and assign pointer
			newTopic := kmsg.NewListOffsetsRequestTopic()
			newTopic.Topic = topic.Topic
			reqTopic = &newTopic // Assign address of the new struct
			leoReqTopics[topic.Topic] = reqTopic
		} else {
			reqTopic = rt
		}

		for _, p := range topic.Partitions {
			// Safely dereference metadata pointer
			metadataStr := ""
			if p.Metadata != nil {
				metadataStr = *p.Metadata
			}

			pInfo := PartitionOffsetInfo{
				Topic:        topic.Topic,
				Partition:    p.Partition,
				CommitOffset: p.Offset,
				Metadata:     metadataStr,
				ErrorCode:    p.ErrorCode,
				Lag:          -1, // Default to -1 (unknown/error)
			}
			if p.ErrorCode != 0 {
				pErrMsg := kerr.ErrorForCode(p.ErrorCode)
				pInfo.ErrorMessage = pErrMsg.Error()
			} else if p.Offset == -1 {
				// Offset -1 means no offset committed for this partition
				pInfo.Lag = 0 // Lag is effectively 0 if nothing is committed
			} else {
				// Only request LEO if commit offset is valid
				reqPartition := kmsg.NewListOffsetsRequestTopicPartition()
				reqPartition.Partition = p.Partition
				reqPartition.Timestamp = -1 // -1 requests the Log End Offset (LEO)
				reqTopic.Partitions = append(reqTopic.Partitions, reqPartition)
			}
			partitionMap[topic.Topic][p.Partition] = &pInfo
		}
	}

	// 3. Fetch LEOs using kmsg.ListOffsetsRequest and RequestSharded
	if len(leoReqTopics) > 0 {
		leoReq := kmsg.NewListOffsetsRequest()
		leoReq.ReplicaID = -1 // Standard client request
		for _, topicReq := range leoReqTopics {
			if len(topicReq.Partitions) > 0 { // Only add topics if they have partitions needing LEO
				leoReq.Topics = append(leoReq.Topics, *topicReq)
			}
		}

		// ListOffsets should be sharded as partitions can be on different brokers
		shardedLeoResp := c.kgoClient.RequestSharded(ctx, &leoReq)
		var leoErrors []error
		leoResults := make(map[string]map[int32]kmsg.ListOffsetsResponseTopicPartition) // topic -> partition -> response partition

		for _, shard := range shardedLeoResp {
			if shard.Err != nil {
				err := fmt.Errorf("ListOffsets shard request failed for broker %d: %w", shard.Meta.NodeID, shard.Err)
				slog.ErrorContext(ctx, err.Error())
				leoErrors = append(leoErrors, err)
				continue
			}
			leoResp, ok := shard.Resp.(*kmsg.ListOffsetsResponse)
			if !ok {
				err := fmt.Errorf("unexpected response type for ListOffsets from broker %d", shard.Meta.NodeID)
				slog.ErrorContext(ctx, err.Error())
				leoErrors = append(leoErrors, err)
				continue
			}

			for _, topic := range leoResp.Topics {
				if _, exists := leoResults[topic.Topic]; !exists {
					leoResults[topic.Topic] = make(map[int32]kmsg.ListOffsetsResponseTopicPartition)
				}
				for _, p := range topic.Partitions {
					leoResults[topic.Topic][p.Partition] = p // Store the partition response
				}
			}
		}

		// 4. Calculate Lag using LEO results
		for topicName, partitions := range partitionMap {
			for partitionID, pInfo := range partitions {
				if pInfo.CommitOffset >= 0 && pInfo.ErrorCode == 0 { // Only calculate if commit was valid
					if leoTopicResults, topicOk := leoResults[topicName]; topicOk {
						if leoPartitionResult, pOk := leoTopicResults[partitionID]; pOk {
							if leoPartitionResult.ErrorCode == 0 {
								pInfo.Lag = leoPartitionResult.Offset - pInfo.CommitOffset
								if pInfo.Lag < 0 {
									pInfo.Lag = 0 // Avoid negative lag
								}
							} else {
								leoErrMsg := kerr.ErrorForCode(leoPartitionResult.ErrorCode)
								slog.WarnContext(ctx, "Error getting LEO for partition", "group", groupID, "topic", topicName, "partition", partitionID, "error", leoErrMsg)
								pInfo.ErrorMessage = fmt.Sprintf("Lag calculation failed: %s", leoErrMsg.Error())
							}
						} else {
							slog.WarnContext(ctx, "LEO result missing for partition", "group", groupID, "topic", topicName, "partition", partitionID)
							pInfo.ErrorMessage = "Lag calculation failed: LEO result missing"
						}
					} else {
						// This case might happen if ListOffsets failed entirely for the brokers holding these partitions
						slog.WarnContext(ctx, "LEO results missing for topic", "group", groupID, "topic", topicName)
						pInfo.ErrorMessage = "Lag calculation failed: LEO results missing for topic"
					}
				}
			}
		}
		if len(leoErrors) > 0 {
			// Log the errors but don't fail the operation as we might have partial results
			slog.WarnContext(ctx, "Some errors occurred when fetching log end offsets",
				"group", groupID, "errors_count", len(leoErrors))
			for i, err := range leoErrors {
				slog.WarnContext(ctx, "Log end offset error detail",
					"group", groupID, "error_index", i, "error", err)
			}
		}
	}

	// 5. Flatten the results
	finalOffsets := make([]PartitionOffsetInfo, 0)
	for _, partitions := range partitionMap {
		for _, pInfo := range partitions {
			finalOffsets = append(finalOffsets, *pInfo)
		}
	}

	return finalOffsets, nil
}

// DescribeConfigs fetches configuration entries for a given resource (topic or broker).
func (c *Client) DescribeConfigs(ctx context.Context, resourceType ConfigResourceType, resourceName string, configKeys []string) (*DescribeConfigsResult, error) {
	slog.InfoContext(ctx, "Describing configs", "resourceType", resourceType, "resourceName", resourceName)

	req := kmsg.NewDescribeConfigsRequest()
	resource := kmsg.NewDescribeConfigsRequestResource()
	resource.ResourceType = resourceType.ToKmsgResourceType()
	resource.ResourceName = resourceName

	// Add specific config keys if provided
	if len(configKeys) > 0 {
		resource.ConfigNames = append(resource.ConfigNames, configKeys...)
	}

	req.Resources = append(req.Resources, resource)

	// DescribeConfigs should be sent to the appropriate broker (controller for broker configs, any broker for topic configs).
	// RequestSharded handles routing correctly.
	shardedResp := c.kgoClient.RequestSharded(ctx, &req)

	var finalResult *DescribeConfigsResult
	var firstError error

	for _, shard := range shardedResp {
		if shard.Err != nil {
			slog.ErrorContext(ctx, "DescribeConfigs request shard error", "broker", shard.Meta.NodeID, "error", shard.Err)
			if firstError == nil {
				firstError = fmt.Errorf("DescribeConfigs request failed for broker %d: %w", shard.Meta.NodeID, shard.Err)
			}
			continue // Try other brokers if possible
		}

		resp, ok := shard.Resp.(*kmsg.DescribeConfigsResponse)
		if !ok {
			slog.ErrorContext(ctx, "Unexpected response type for DescribeConfigs request", "broker", shard.Meta.NodeID)
			if firstError == nil {
				firstError = fmt.Errorf("unexpected DescribeConfigs response type from broker %d", shard.Meta.NodeID)
			}
			continue
		}

		// Expecting one resource result per shard usually, but loop just in case
		for _, resResult := range resp.Resources {
			// Match the resource we requested
			if resResult.ResourceType == resourceType.ToKmsgResourceType() && resResult.ResourceName == resourceName {
				result := &DescribeConfigsResult{
					ResourceType: resourceType.String(), // Convert enum to string
					ResourceName: resourceName,
					ErrorCode:    resResult.ErrorCode,
				}
				if resResult.ErrorCode != 0 {
					errMsg := kerr.ErrorForCode(resResult.ErrorCode)
					result.ErrorMessage = errMsg.Error()
					// Return immediately if the resource itself had an error
					return result, fmt.Errorf("error describing configs for %s '%s': %w", resourceType.String(), resourceName, errMsg)
				}

				result.Configs = make([]ConfigEntry, 0, len(resResult.Configs))
				for _, cfg := range resResult.Configs {
					// Safely dereference value pointer
					valStr := ""
					if cfg.Value != nil {
						valStr = *cfg.Value
					}
					result.Configs = append(result.Configs, ConfigEntry{
						Name:        cfg.Name,
						Value:       valStr,
						IsDefault:   cfg.IsDefault,
						IsReadOnly:  cfg.ReadOnly,
						IsSensitive: cfg.IsSensitive,
						Source:      cfg.Source.String(), // Convert enum to string
					})
				}
				finalResult = result
				// Found the resource, no need to check other shards for this resource
				goto foundResource
			}
		}
	}

foundResource:
	if finalResult != nil {
		return finalResult, nil
	}

	// If loop finished and finalResult is still nil, the resource wasn't found or there was an error
	if firstError != nil {
		return nil, firstError // Return the first broker communication error encountered
	}

	// If no communication errors but resource not found in any response
	return nil, fmt.Errorf("resource %s '%s' not found in DescribeConfigs response", resourceType.String(), resourceName)
}

// GetClusterOverview retrieves high-level cluster health information.
func (c *Client) GetClusterOverview(ctx context.Context) (*ClusterOverviewResult, error) {
	req := kmsg.NewMetadataRequest()
	req.Topics = nil // Request metadata for all topics
	req.AllowAutoTopicCreation = false

	shardedResp := c.kgoClient.RequestSharded(ctx, &req)

	overview := &ClusterOverviewResult{
		ControllerID: -1, // Default if not found
	}
	var firstError error
	offlineBrokers := make(map[int32]struct{})
	topicSet := make(map[string]struct{}) // To count unique non-internal topics

	for _, shard := range shardedResp {
		if shard.Err != nil {
			slog.ErrorContext(ctx, "Cluster overview metadata shard error", "broker", shard.Meta.NodeID, "error", shard.Err)
			offlineBrokers[shard.Meta.NodeID] = struct{}{}
			if firstError == nil {
				firstError = fmt.Errorf("metadata request failed for broker %d: %w", shard.Meta.NodeID, shard.Err)
			}
			continue // Continue processing results from other brokers
		}

		resp, ok := shard.Resp.(*kmsg.MetadataResponse)
		if !ok {
			slog.ErrorContext(ctx, "Unexpected response type for cluster overview metadata", "broker", shard.Meta.NodeID)
			if firstError == nil {
				firstError = fmt.Errorf("unexpected metadata response type from broker %d", shard.Meta.NodeID)
			}
			continue
		}

		// Update controller ID if found (should be consistent across responses)
		if resp.ControllerID != -1 {
			overview.ControllerID = resp.ControllerID
		}

		// Count brokers (implicitly includes brokers that responded)
		// Note: This might slightly undercount if a broker is up but fails the metadata request specifically.
		// A more accurate count might require a separate DescribeCluster request if available/needed.
		overview.BrokerCount = len(resp.Brokers)

		// Process topics and partitions
		for _, topic := range resp.Topics {
			// Skip topics with errors at the topic level
			if topic.ErrorCode != 0 {
				errMsg := kerr.ErrorForCode(topic.ErrorCode)
				topicName := "unknown"
				if topic.Topic != nil {
					topicName = *topic.Topic
				}
				slog.WarnContext(ctx, "Skipping topic in overview due to error", "topic", topicName, "error", errMsg)
				continue
			}

			if topic.Topic != nil {
				// Count unique non-internal topics
				if !topic.IsInternal {
					topicSet[*topic.Topic] = struct{}{}
				}

				for _, p := range topic.Partitions {
					overview.PartitionCount++

					// Check for offline partitions (e.g., no leader)
					if p.ErrorCode != 0 || p.Leader == -1 {
						overview.OfflinePartitionsCount++
						if p.ErrorCode != 0 {
							pErrMsg := kerr.ErrorForCode(p.ErrorCode)
							slog.DebugContext(ctx, "Offline partition detected", "topic", *topic.Topic, "partition", p.Partition, "error", pErrMsg)
						} else {
							slog.DebugContext(ctx, "Offline partition detected (no leader)", "topic", *topic.Topic, "partition", p.Partition)
						}
					}

					// Check for under-replicated partitions (ISR < Replicas)
					// Only check if the partition is not already offline
					if p.ErrorCode == 0 && p.Leader != -1 && len(p.ISR) < len(p.Replicas) {
						overview.UnderReplicatedPartitionsCount++
						slog.DebugContext(ctx, "Under-replicated partition detected", "topic", *topic.Topic, "partition", p.Partition, "isr_count", len(p.ISR), "replica_count", len(p.Replicas))
					}
				}
			}
		}
	}

	overview.TopicCount = len(topicSet)

	// Populate offline broker IDs
	if len(offlineBrokers) > 0 {
		overview.OfflineBrokerIDs = make([]int32, 0, len(offlineBrokers))
		for id := range offlineBrokers {
			overview.OfflineBrokerIDs = append(overview.OfflineBrokerIDs, id)
		}
	}

	// If metadata failed entirely for all brokers, return the first error
	if overview.ControllerID == -1 && firstError != nil {
		overview.ErrorMessage = fmt.Sprintf("Failed to retrieve complete cluster metadata: %v", firstError)
		// overview.ErrorCode could be set based on firstError if needed
		return overview, firstError
	}

	// If some brokers failed, include a warning in the message
	if firstError != nil {
		overview.ErrorMessage = fmt.Sprintf("Warning: Failed to retrieve metadata from some brokers: %v", firstError)
	}

	return overview, nil
}

// Close gracefully shuts down the Kafka client.
func (c *Client) Close() {
	if c.kgoClient != nil {
		c.kgoClient.Close()
	}
}

// StringToResourceType implements the interface method by delegating to the package function
func (c *Client) StringToResourceType(resourceTypeStr string) (ConfigResourceType, error) {
	return StringToResourceType(resourceTypeStr)
}
