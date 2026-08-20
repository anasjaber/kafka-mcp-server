package mcp

import (
	"context"
	"encoding/json"
	"fmt"
	"log/slog"
	"math"

	"github.com/mark3labs/mcp-go/mcp"
	"github.com/mark3labs/mcp-go/server" // Import directly without alias
	"github.com/tuannvm/kafka-mcp-server/internal/config"
	"github.com/tuannvm/kafka-mcp-server/internal/kafka"
)

// RegisterTools defines and registers MCP tools with the server.
// Updated signature to accept config.Config
func RegisterTools(s *server.MCPServer, kafkaClient kafka.KafkaClient, cfg config.Config) {
	// --- produce_message tool definition and handler ---
	produceTool := mcp.NewTool("produce_message",
		mcp.WithDescription("Produces a single message to a specified Kafka topic. Use this tool when you need to send data, events, or notifications to a Kafka topic. The message can include an optional key for partitioning and routing."),
		mcp.WithString("topic", mcp.Required(), mcp.Description("The name of the Kafka topic to send the message to. Must be an existing topic name.")),
		mcp.WithString("key", mcp.Description("Optional message key used for partitioning. Messages with the same key will be sent to the same partition. Leave empty for random partitioning.")),
		mcp.WithString("value", mcp.Required(), mcp.Description("The message content/payload to send. Can be plain text, JSON, or any string data.")),
	)

	s.AddTool(produceTool, func(ctx context.Context, req mcp.CallToolRequest) (*mcp.CallToolResult, error) { // Use mcp.CallToolRequest, mcp.CallToolResult
		topic := req.GetString("topic", "")
		keyArg := req.GetString("key", "")
		value := req.GetString("value", "")

		if topic == "" {
			return mcp.NewToolResultError("Missing required parameter: topic (string)"), nil
		}
		if value == "" {
			return mcp.NewToolResultError("Missing required parameter: value (string)"), nil
		}

		// Do not log raw keys; just indicate presence to avoid accidental PII leakage.
		slog.InfoContext(ctx, "Executing produce_message tool", "topic", topic, "hasKey", keyArg != "")

		// Empty key => nil for random partitioning; non-empty => use provided key.
		var key []byte
		if keyArg != "" {
			key = []byte(keyArg)
		} // else keep nil
		err := kafkaClient.ProduceMessage(ctx, topic, key, []byte(value))
		if err != nil {
			slog.ErrorContext(ctx, "Failed to produce message", "error", err)
			return mcp.NewToolResultError(err.Error()), nil // Use mcp.NewToolResultError
		}

		slog.InfoContext(ctx, "Message produced successfully", "topic", topic)
		return mcp.NewToolResultText("Message produced successfully to topic " + topic), nil // Use mcp.NewToolResultText
	})

	// --- consume_messages tool definition and handler ---
	consumeTool := mcp.NewTool("consume_messages",
		mcp.WithDescription("Consumes messages from one or more Kafka topics in a single batch operation. Use this tool to retrieve recent messages for analysis, monitoring, or processing. Messages are consumed from the latest available offsets. Offsets are committed automatically unless the server runs with KAFKA_AUTO_COMMIT=false, in which case nothing is committed here and you must call commit_offsets with the topic/partition/offset of each message you have durably processed. Only one batch may be outstanding at a time: while a previous batch is uncommitted this tool returns an error rather than handing out more messages."),
		mcp.WithArray("topics", mcp.Required(), mcp.Description("Array of Kafka topic names to consume messages from. Each topic must exist in the cluster."), mcp.Items(map[string]any{"type": "string"})),
		mcp.WithNumber("max_messages", mcp.Description("Maximum number of messages to consume across all topics (default: 10). Use higher values for bulk processing, lower values for quick sampling.")),
		mcp.WithBoolean("discard_outstanding", mcp.Description("Abandon the previous uncommitted batch and consume anyway (default: false). The consumer is REWOUND to the first message of that batch, so this call returns those same messages again rather than stepping past them - which is what makes a retry after a failed run see the work it did not finish. Nothing was committed, so the group's recorded progress is unchanged either way.")),
	)

	s.AddTool(consumeTool, func(ctx context.Context, req mcp.CallToolRequest) (*mcp.CallToolResult, error) { // Use mcp.CallToolRequest, mcp.CallToolResult
		topicsArg := req.GetStringSlice("topics", []string{})

		// Handle max_messages parameter with default
		maxMessages := int(req.GetFloat("max_messages", 10))
		discardOutstanding := req.GetBool("discard_outstanding", false)

		// Use the topics directly since GetStringSlice returns []string
		topics := topicsArg

		if len(topics) == 0 {
			return mcp.NewToolResultError("No valid topics provided."), nil // Use mcp.NewToolResultError
		}

		slog.InfoContext(ctx, "Executing consume_messages tool", "topics", topics, "maxMessages", maxMessages, "discardOutstanding", discardOutstanding)

		// Call the client method
		messages, err := kafkaClient.ConsumeMessages(ctx, topics, maxMessages, discardOutstanding)
		if err != nil {
			slog.ErrorContext(ctx, "Failed to consume messages", "error", err)
			return mcp.NewToolResultError(fmt.Sprintf("Failed to consume messages: %v", err)), nil // Use mcp.NewToolResultError
		}

		slog.InfoContext(ctx, "Successfully consumed messages", "count", len(messages))

		// Marshal result to JSON
		jsonData, marshalErr := json.Marshal(messages)
		if marshalErr != nil {
			slog.ErrorContext(ctx, "Failed to marshal consumed messages to JSON", "error", marshalErr)
			return mcp.NewToolResultError("Internal server error: failed to marshal results"), nil // Use mcp.NewToolResultError
		}

		// Return JSON as text
		return mcp.NewToolResultText(string(jsonData)), nil // Use mcp.NewToolResultText
	})

	// --- commit_offsets tool definition and handler ---
	commitOffsetsTool := mcp.NewTool("commit_offsets",
		mcp.WithDescription("Commits consumer group offsets for messages returned by consume_messages, so they are not re-delivered. Only usable when the server runs with KAFKA_AUTO_COMMIT=false; otherwise offsets are already committed at poll time and this tool returns an error. For each entry pass the offset of the LAST message you successfully processed on that topic/partition: the server commits that offset plus one, because a Kafka committed offset means 'the next offset to read'. Call this only after the messages are durably processed - that is what makes delivery at-least-once."),
		mcp.WithArray("offsets", mcp.Required(), mcp.Description("Array of offsets to commit. Each element is an object with 'topic' (string), 'partition' (number) and 'offset' (number, the last processed offset on that partition, taken straight from a consume_messages result)."),
			mcp.Items(map[string]any{
				"type": "object",
				"properties": map[string]any{
					"topic":     map[string]any{"type": "string", "description": "Kafka topic name."},
					"partition": map[string]any{"type": "number", "description": "Partition ID."},
					"offset":    map[string]any{"type": "number", "description": "Offset of the last successfully processed message on this partition."},
				},
				"required": []string{"topic", "partition", "offset"},
			})),
	)

	s.AddTool(commitOffsetsTool, func(ctx context.Context, req mcp.CallToolRequest) (*mcp.CallToolResult, error) {
		offsets, err := parseCommitOffsets(cfg, req.GetArguments())
		if err != nil {
			slog.ErrorContext(ctx, "Rejected commit_offsets request", "error", err)
			return mcp.NewToolResultError(err.Error()), nil
		}

		slog.InfoContext(ctx, "Executing commit_offsets tool", "partitionCount", len(offsets))

		// The result is built from the commits that were actually sent, so it
		// reports real progress. Deriving it from the caller's input instead
		// claimed every entry was committed: inputs 99 and 10 on one partition
		// reported "committed 100 and 11" when only 100 ever reached Kafka.
		result, err := kafkaClient.CommitOffsets(ctx, offsets)
		if err != nil {
			slog.ErrorContext(ctx, "Failed to commit offsets", "error", err)
			return mcp.NewToolResultError(fmt.Sprintf("Failed to commit offsets: %v", err)), nil
		}

		jsonData, marshalErr := json.MarshalIndent(result, "", "  ")
		if marshalErr != nil {
			slog.ErrorContext(ctx, "Failed to marshal committed offsets to JSON", "error", marshalErr)
			return mcp.NewToolResultError("Internal server error: failed to marshal results"), nil
		}

		slog.InfoContext(ctx, "Finished committing offsets", "committedPartitions", len(result.Committed), "withheldOffsets", len(result.Withheld))
		return mcp.NewToolResultText(string(jsonData)), nil
	})

	// --- NEW: List Brokers Tool ---
	listBrokersTool := mcp.NewTool("list_brokers",
		mcp.WithDescription("Lists all configured Kafka broker addresses that the server is connecting to. Use this tool to verify connectivity and understand the cluster topology. Returns the broker hostnames and ports as configured."),
		// No parameters needed
	)

	s.AddTool(listBrokersTool, func(ctx context.Context, req mcp.CallToolRequest) (*mcp.CallToolResult, error) { // Use mcp.CallToolRequest, mcp.CallToolResult
		slog.InfoContext(ctx, "Executing list_brokers tool")

		brokers := cfg.KafkaBrokers // Access brokers from config

		// Marshal broker list to JSON
		jsonData, marshalErr := json.Marshal(brokers)
		if marshalErr != nil {
			slog.ErrorContext(ctx, "Failed to marshal broker list to JSON", "error", marshalErr)
			return mcp.NewToolResultError("Internal server error: failed to marshal results"), nil // Use mcp.NewToolResultError
		}

		slog.InfoContext(ctx, "Successfully retrieved broker list", "brokers", brokers)
		// Return JSON as text
		return mcp.NewToolResultText(string(jsonData)), nil // Use mcp.NewToolResultText
	})

	// --- NEW: Describe Topic Tool ---
	describeTopicTool := mcp.NewTool("describe_topic",
		mcp.WithDescription("Provides comprehensive metadata and configuration details for a specific Kafka topic. Returns information about partitions, replication factors, leaders, replicas, and in-sync replicas (ISRs). Use this tool to understand topic structure, troubleshoot replication issues, or verify topic configuration."),
		mcp.WithString("topic_name", mcp.Required(), mcp.Description("The exact name of the Kafka topic to describe. Topic names are case-sensitive and must exist in the cluster.")),
	)

	s.AddTool(describeTopicTool, func(ctx context.Context, req mcp.CallToolRequest) (*mcp.CallToolResult, error) {
		topicName := req.GetString("topic_name", "")
		if topicName == "" {
			return mcp.NewToolResultError("Missing required parameter: topic_name"), nil
		}

		slog.InfoContext(ctx, "Executing describe_topic tool", "topic", topicName)

		// Call the client method
		metadata, err := kafkaClient.DescribeTopic(ctx, topicName)
		if err != nil {
			slog.ErrorContext(ctx, "Failed to describe topic", "topic", topicName, "error", err)
			// Pass the specific error message from the client
			return mcp.NewToolResultError(fmt.Sprintf("Failed to describe topic '%s': %v", topicName, err)), nil
		}

		slog.InfoContext(ctx, "Successfully described topic", "topic", topicName)

		// Marshal result to JSON
		jsonData, marshalErr := json.MarshalIndent(metadata, "", "  ") // Use MarshalIndent for readability
		if marshalErr != nil {
			slog.ErrorContext(ctx, "Failed to marshal topic metadata to JSON", "topic", topicName, "error", marshalErr)
			return mcp.NewToolResultError("Internal server error: failed to marshal results"), nil
		}

		// Return JSON as text
		return mcp.NewToolResultText(string(jsonData)), nil
	})

	// --- NEW: List Consumer Groups Tool ---
	listGroupsTool := mcp.NewTool("list_consumer_groups",
		mcp.WithDescription("Enumerates all consumer groups known by the Kafka cluster, including their current states. Use this tool to discover active consumer applications, monitor consumer group health, or identify unused consumer groups. Returns group IDs, states, and error codes."),
		// No parameters needed for this tool
	)

	s.AddTool(listGroupsTool, func(ctx context.Context, req mcp.CallToolRequest) (*mcp.CallToolResult, error) {
		slog.InfoContext(ctx, "Executing list_consumer_groups tool")

		// Call the client method
		groups, err := kafkaClient.ListConsumerGroups(ctx)
		if err != nil {
			slog.ErrorContext(ctx, "Failed to list consumer groups", "error", err)
			return mcp.NewToolResultError(fmt.Sprintf("Failed to list consumer groups: %v", err)), nil
		}

		slog.InfoContext(ctx, "Successfully listed consumer groups", "count", len(groups))

		// Marshal result to JSON
		jsonData, marshalErr := json.MarshalIndent(groups, "", "  ") // Use MarshalIndent for readability
		if marshalErr != nil {
			slog.ErrorContext(ctx, "Failed to marshal consumer group list to JSON", "error", marshalErr)
			return mcp.NewToolResultError("Internal server error: failed to marshal results"), nil
		}

		// Return JSON as text
		return mcp.NewToolResultText(string(jsonData)), nil
	})

	// --- NEW: Describe Consumer Group Tool ---
	describeGroupTool := mcp.NewTool("describe_consumer_group",
		mcp.WithDescription("Provides detailed information about a specific consumer group including its current state, active members, partition assignments, and optionally offset and lag information. Use this tool to troubleshoot consumer lag, monitor group membership, or analyze partition distribution across consumers."),
		mcp.WithString("group_id", mcp.Required(), mcp.Description("The unique identifier of the consumer group to describe. Must be an existing consumer group registered with the cluster.")),
		mcp.WithBoolean("include_offsets", mcp.Description("Whether to include detailed partition offset and lag information (default: false). Enabling this provides commit offsets, current lag, and end offsets but may be slower for groups with many partitions.")),
	)

	s.AddTool(describeGroupTool, func(ctx context.Context, req mcp.CallToolRequest) (*mcp.CallToolResult, error) {
		groupID := req.GetString("group_id", "")
		if groupID == "" {
			return mcp.NewToolResultError("Missing required parameter: group_id"), nil
		}

		// Handle default for include_offsets
		includeOffsets := req.GetBool("include_offsets", false)

		slog.InfoContext(ctx, "Executing describe_consumer_group tool", "group", groupID, "includeOffsets", includeOffsets)

		// Call the client method
		groupDetails, err := kafkaClient.DescribeConsumerGroup(ctx, groupID, includeOffsets)
		if err != nil {
			slog.ErrorContext(ctx, "Failed to describe consumer group", "group", groupID, "error", err)
			// Pass the specific error message from the client
			return mcp.NewToolResultError(fmt.Sprintf("Failed to describe consumer group '%s': %v", groupID, err)), nil
		}

		slog.InfoContext(ctx, "Successfully described consumer group", "group", groupID)

		// Marshal result to JSON
		jsonData, marshalErr := json.MarshalIndent(groupDetails, "", "  ") // Use MarshalIndent for readability
		if marshalErr != nil {
			slog.ErrorContext(ctx, "Failed to marshal consumer group details to JSON", "group", groupID, "error", marshalErr)
			return mcp.NewToolResultError("Internal server error: failed to marshal results"), nil
		}

		// Return JSON as text
		return mcp.NewToolResultText(string(jsonData)), nil
	})

	// --- NEW: Describe Configs Tool ---
	describeConfigsTool := mcp.NewTool("describe_configs",
		mcp.WithDescription("Retrieves configuration settings for Kafka resources such as topics or brokers. Use this tool to examine retention policies, replication settings, segment sizes, cleanup policies, and other configuration parameters. Helps troubleshoot performance issues and verify configuration compliance."),
		mcp.WithString("resource_type", mcp.Required(), mcp.Description("Type of Kafka resource to query. Must be either 'topic' (for topic-specific configs) or 'broker' (for broker-specific configs).")),
		mcp.WithString("resource_name", mcp.Required(), mcp.Description("Name of the resource to describe. For topics: use the exact topic name. For brokers: use the broker ID (numeric string like '1', '2', etc.).")),
		mcp.WithArray("config_keys", mcp.Description("Optional array of specific configuration keys to retrieve (e.g., ['retention.ms', 'segment.bytes']). If omitted, returns all non-default configuration values for the resource."), mcp.Items(map[string]any{"type": "string"})),
	)

	s.AddTool(describeConfigsTool, func(ctx context.Context, req mcp.CallToolRequest) (*mcp.CallToolResult, error) {
		resourceTypeStr := req.GetString("resource_type", "")
		if resourceTypeStr != "topic" && resourceTypeStr != "broker" {
			return mcp.NewToolResultError("Missing or invalid required parameter: resource_type (must be 'topic' or 'broker')"), nil
		}
		resourceName := req.GetString("resource_name", "")
		if resourceName == "" {
			return mcp.NewToolResultError("Missing required parameter: resource_name"), nil
		}

		configKeys := req.GetStringSlice("config_keys", []string{})

		// Map string type to ConfigResourceType
		resourceType, err := kafkaClient.StringToResourceType(resourceTypeStr)
		if err != nil {
			return mcp.NewToolResultError(fmt.Sprintf("Invalid resource_type: %s", resourceTypeStr)), nil
		}

		slog.InfoContext(ctx, "Executing describe_configs tool", "resourceType", resourceTypeStr, "resourceName", resourceName, "configKeys", configKeys)

		// Call the client method
		configDetails, err := kafkaClient.DescribeConfigs(ctx, resourceType, resourceName, configKeys)
		if err != nil {
			slog.ErrorContext(ctx, "Failed to describe configs", "resourceType", resourceTypeStr, "resourceName", resourceName, "error", err)
			return mcp.NewToolResultError(fmt.Sprintf("Failed to describe configs for %s '%s': %v", resourceTypeStr, resourceName, err)), nil
		}

		slog.InfoContext(ctx, "Successfully described configs", "resourceType", resourceTypeStr, "resourceName", resourceName)

		// Marshal result to JSON
		jsonData, marshalErr := json.MarshalIndent(configDetails, "", "  ")
		if marshalErr != nil {
			slog.ErrorContext(ctx, "Failed to marshal config details to JSON", "resourceType", resourceTypeStr, "resourceName", resourceName, "error", marshalErr)
			return mcp.NewToolResultError("Internal server error: failed to marshal results"), nil
		}

		// Return JSON as text
		return mcp.NewToolResultText(string(jsonData)), nil
	})

	// --- NEW: Cluster Overview Tool ---
	clusterOverviewTool := mcp.NewTool("cluster_overview",
		mcp.WithDescription("Provides a comprehensive health summary of the entire Kafka cluster including broker status, controller information, topic and partition counts, and replication health metrics. Use this tool for cluster monitoring, health checks, and getting a quick overview of cluster state and potential issues."),
		// No parameters needed for this tool
	)

	s.AddTool(clusterOverviewTool, func(ctx context.Context, req mcp.CallToolRequest) (*mcp.CallToolResult, error) {
		slog.InfoContext(ctx, "Executing cluster_overview tool")

		// Call the client method
		overview, err := kafkaClient.GetClusterOverview(ctx)
		if err != nil {
			// Log the error, but potentially return partial overview data if available
			slog.ErrorContext(ctx, "Failed to get complete cluster overview", "error", err)
			// If overview is non-nil, it might contain partial data + error message
			if overview != nil {
				// Marshal partial result to JSON
				jsonData, marshalErr := json.MarshalIndent(overview, "", "  ")
				if marshalErr != nil {
					slog.ErrorContext(ctx, "Failed to marshal partial cluster overview to JSON", "error", marshalErr)
					return mcp.NewToolResultError("Internal server error: failed to marshal partial results"), nil
				}
				// Return partial data with a warning
				return mcp.NewToolResultText(fmt.Sprintf("Warning: Could not retrieve complete overview. Partial data: %s", string(jsonData))), nil
			}
			// If overview is nil, return a generic error
			return mcp.NewToolResultError(fmt.Sprintf("Failed to get cluster overview: %v", err)), nil
		}

		slog.InfoContext(ctx, "Successfully retrieved cluster overview")

		// Marshal full result to JSON
		jsonData, marshalErr := json.MarshalIndent(overview, "", "  ")
		if marshalErr != nil {
			slog.ErrorContext(ctx, "Failed to marshal cluster overview to JSON", "error", marshalErr)
			return mcp.NewToolResultError("Internal server error: failed to marshal results"), nil
		}

		// Return JSON as text
		return mcp.NewToolResultText(string(jsonData)), nil
	})

	// --- list_topics tool definition and handler ---
	listTopicsTool := mcp.NewTool("list_topics",
		mcp.WithDescription("Retrieves a complete list of all topics in the Kafka cluster along with their metadata including partition counts, replication factors, and internal topic flags. Use this tool to discover available topics, understand cluster topology, or inventory data streams in the cluster."),
	)

	s.AddTool(listTopicsTool, func(ctx context.Context, req mcp.CallToolRequest) (*mcp.CallToolResult, error) {
		slog.InfoContext(ctx, "Executing list_topics tool")

		// Call the ListTopics method from the KafkaClient interface
		topics, err := kafkaClient.ListTopics(ctx)
		if err != nil {
			slog.ErrorContext(ctx, "Failed to list topics", "error", err)
			return mcp.NewToolResultError(fmt.Sprintf("Failed to list topics: %v", err)), nil
		}

		// For each topic, get additional metadata like partition count and replication factor
		topicsWithMetadata := make([]map[string]interface{}, 0, len(topics))

		for _, topicName := range topics {
			// Get detailed metadata for each topic
			metadata, err := kafkaClient.DescribeTopic(ctx, topicName)
			if err != nil {
				slog.WarnContext(ctx, "Failed to get metadata for topic", "topic", topicName, "error", err)
				// Continue with the next topic instead of failing entirely
				topicsWithMetadata = append(topicsWithMetadata, map[string]interface{}{
					"name":  topicName,
					"error": err.Error(),
				})
				continue
			}

			// Calculate partition count and replication factor
			partitionCount := len(metadata.Partitions)

			// Find the most common replication factor (assuming it's consistent across partitions)
			replicationFactor := 0
			if partitionCount > 0 && len(metadata.Partitions) > 0 {
				replicationFactor = len(metadata.Partitions[0].Replicas)
			}

			topicsWithMetadata = append(topicsWithMetadata, map[string]interface{}{
				"name":               topicName,
				"partition_count":    partitionCount,
				"replication_factor": replicationFactor,
				"is_internal":        metadata.IsInternal,
			})
		}

		// Marshal to JSON
		jsonData, err := json.Marshal(topicsWithMetadata)
		if err != nil {
			slog.ErrorContext(ctx, "Failed to marshal topics to JSON", "error", err)
			return mcp.NewToolResultError(fmt.Sprintf("Internal error: %v", err)), nil
		}

		slog.InfoContext(ctx, "Successfully listed topics", "count", len(topics))
		return mcp.NewToolResultText(string(jsonData)), nil
	})

	// TODO: Add admin tools (create_topic, delete_topic, etc.)
}

// parseCommitOffsets validates the arguments of the commit_offsets tool.
//
// It rejects the call outright when the server is running with auto-commit on:
// a caller that manually commits while kgo is also committing at poll time has
// a correctness bug, and silently succeeding would hide it.
func parseCommitOffsets(cfg config.Config, args map[string]any) ([]kafka.TopicPartitionOffset, error) {
	if cfg.KafkaAutoCommit {
		return nil, fmt.Errorf("commit_offsets is unavailable: the server runs with KAFKA_AUTO_COMMIT=true, so offsets are already committed when messages are polled. Restart the server with KAFKA_AUTO_COMMIT=false to take manual control of commits")
	}

	raw, ok := args["offsets"].([]any)
	if !ok {
		return nil, fmt.Errorf("missing or invalid required parameter: offsets (array of {topic, partition, offset})")
	}
	if len(raw) == 0 {
		return nil, fmt.Errorf("parameter 'offsets' must contain at least one entry")
	}

	offsets := make([]kafka.TopicPartitionOffset, 0, len(raw))
	for i, item := range raw {
		entry, ok := item.(map[string]any)
		if !ok {
			return nil, fmt.Errorf("offsets[%d] must be an object with 'topic', 'partition' and 'offset'", i)
		}

		topic, ok := entry["topic"].(string)
		if !ok || topic == "" {
			return nil, fmt.Errorf("offsets[%d].topic must be a non-empty string", i)
		}

		partition, err := wholeNumber(entry["partition"])
		if err != nil {
			return nil, fmt.Errorf("offsets[%d].partition must be a non-negative whole number: %w", i, err)
		}
		if partition < 0 || partition > math.MaxInt32 {
			return nil, fmt.Errorf("offsets[%d].partition must be a non-negative whole number no larger than %d, got %d", i, int64(math.MaxInt32), partition)
		}

		offset, err := wholeNumber(entry["offset"])
		if err != nil {
			return nil, fmt.Errorf("offsets[%d].offset must be a non-negative whole number: %w", i, err)
		}
		if offset < 0 {
			return nil, fmt.Errorf("offsets[%d].offset must be a non-negative whole number, got %d", i, offset)
		}

		offsets = append(offsets, kafka.TopicPartitionOffset{
			Topic:     topic,
			Partition: int32(partition),
			Offset:    offset,
		})
	}

	return offsets, nil
}

// maxExactJSONInt is 2^53, the largest integer a float64 can hold without
// losing its neighbours. Above it the representable values are spaced 2 or more
// apart, so an integer that arrives here is not necessarily the integer that
// was sent.
const maxExactJSONInt = 1 << 53

// wholeNumber extracts an integer from a JSON number (always a float64 once
// decoded), rejecting fractional values that would silently truncate and
// values too large for the decoding to have been lossless.
func wholeNumber(v any) (int64, error) {
	f, ok := v.(float64)
	if !ok {
		return 0, fmt.Errorf("not a number")
	}
	// Trunc rejects fractions and NaN.
	if f != math.Trunc(f) {
		return 0, fmt.Errorf("not a whole number")
	}
	// The magnitude bound rejects infinities and, more importantly, integers
	// that JSON decoding has already corrupted: offset 9007199254740995 becomes
	// 9007199254740996 on the way in, and committing that would skip a record
	// the caller never processed. It looks whole, so nothing downstream can tell
	// it apart from a value that really was sent.
	if math.Abs(f) > maxExactJSONInt {
		return 0, fmt.Errorf("magnitude exceeds 2^53 (%d), above which JSON numbers cannot be decoded exactly, so this value may not be the one that was sent", int64(maxExactJSONInt))
	}
	return int64(f), nil
}
