package config

import (
	"log/slog"
	"os"
	"strconv"
	"strings"
	"time"
)

// Config holds the application configuration.
type Config struct {
	KafkaBrokers  []string // List of Kafka broker addresses
	KafkaClientID string   // Kafka client ID
	// KafkaConsumerGroup is the consumer group this server joins. It is a
	// separate identity from KafkaClientID: the client ID only labels the
	// connection, while the group ID decides whose progress this server shares
	// and which partitions it is assigned. They used to be the same value, so
	// two deployments left on the defaults silently joined one group and split
	// the partitions between them, each seeing half the messages. Defaults to
	// KafkaClientID so existing deployments keep their current group.
	KafkaConsumerGroup string
	MCPTransport       string // MCP transport method ("stdio" or "http")

	// SASL Configuration
	SASLMechanism string // "plain", "scram-sha-256", "scram-sha-512", or "" (disabled)
	SASLUser      string
	SASLPassword  string

	// TLS Configuration
	TLSEnable             bool // Whether to enable TLS
	TLSInsecureSkipVerify bool // Whether to skip TLS certificate verification (use with caution!)
	// TODO: Add paths for CA cert, client cert, client key if needed

	// Consumer Configuration
	// KafkaAutoCommit controls whether consumed offsets are committed automatically
	// at poll time (true) or only when the caller invokes the commit_offsets tool
	// (false, default). The default is false because it preserves this server's
	// long-standing behaviour: NewClient has always passed kgo.DisableAutoCommit()
	// unconditionally, so offsets were never committed at all. Defaulting to true
	// would make every existing deployment start committing at poll time — the
	// exact at-most-once data-loss window this option exists to close.
	KafkaAutoCommit bool

	// KafkaMaxPollWaitMs caps how long consume_messages waits when the topic has
	// nothing new. A scheduled poller hits an empty topic most of the time, and
	// that must return an empty batch quickly rather than block until the
	// caller times out and reports a failure.
	KafkaMaxPollWaitMs int

	// KafkaConsumeResetOffset picks where a consumer group starts reading a
	// partition it has NO committed offset for, and where it resumes after an
	// OffsetOutOfRange. It is the same knob as the Java client's
	// auto.offset.reset: "earliest" | "latest".
	//
	// Empty means "do not set it", leaving franz-go's own default in place, so
	// existing deployments keep behaving exactly as they did. Making this
	// explicit matters because the default is easy to guess wrong: a group
	// parked at the tail returns an empty batch with no error, which reads as
	// "the topic is empty" when the topic in fact holds a full backlog.
	//
	// It does NOT override committed offsets. A group that has already
	// recorded progress resumes from that progress whatever this says; moving
	// one is a `kafka-consumer-groups.sh --reset-offsets` job.
	KafkaConsumeResetOffset string

	// HTTP Server Configuration
	HTTPPort int // HTTP server port (default: 8080)

	// OAuth Configuration
	OAuthEnabled   bool
	OAuthMode      string // "native" or "proxy"
	OAuthProvider  string // "hmac", "okta", "google", "azure"
	OAuthServerURL string // Base URL for the MCP server

	// OIDC Configuration
	OIDCIssuer       string
	OIDCClientID     string
	OIDCClientSecret string
	OIDCAudience     string

	// Proxy Mode Configuration
	OAuthRedirectURIs string // Comma-separated redirect URIs
	JWTSecret         string // Will be converted to []byte for oauth library
}

// LoadConfig loads configuration from environment variables.
func LoadConfig() Config {
	brokers := getEnv("KAFKA_BROKERS", "localhost:9092")
	clientID := getEnv("KAFKA_CLIENT_ID", "kafka-mcp-server")
	// Falls back to the client ID, which is the group these deployments have
	// always joined, so setting nothing changes nothing.
	consumerGroup := getEnv("KAFKA_CONSUMER_GROUP", clientID)
	if consumerGroup == "" {
		// Set-but-blank means "not configured", not "join the group named ''".
		consumerGroup = clientID
	}
	mcpTransport := getEnv("MCP_TRANSPORT", "stdio")

	// SASL Env Vars
	saslMechanism := strings.ToLower(getEnv("KAFKA_SASL_MECHANISM", ""))
	saslUser := getEnv("KAFKA_SASL_USER", "")
	saslPassword := getEnv("KAFKA_SASL_PASSWORD", "")

	// TLS Env Vars
	tlsEnableStr := getEnv("KAFKA_TLS_ENABLE", "false")
	tlsInsecureSkipVerifyStr := getEnv("KAFKA_TLS_INSECURE_SKIP_VERIFY", "false")

	tlsEnable, _ := strconv.ParseBool(tlsEnableStr)
	tlsInsecureSkipVerify, _ := strconv.ParseBool(tlsInsecureSkipVerifyStr)

	// Consumer Env Vars.
	// Defaults to false, matching how this server has always behaved (NewClient
	// passes kgo.DisableAutoCommit unconditionally). An unparseable value must
	// fall back to the same safe default rather than silently begin committing
	// at poll time, which would reintroduce the at-most-once loss window.
	kafkaMaxPollWaitMs := 5000
	if v := getEnv("KAFKA_MAX_POLL_WAIT_MS", ""); v != "" {
		if n, err := strconv.Atoi(v); err == nil && n > 0 {
			kafkaMaxPollWaitMs = n
		} else {
			slog.Warn("Invalid KAFKA_MAX_POLL_WAIT_MS value, using default", "value", v, "default", kafkaMaxPollWaitMs)
		}
	}

	// Validated here rather than at the call site so an unrecognised value
	// cannot silently pick a start position: it warns and falls back to
	// franz-go's default, which is what an unset variable already gives.
	consumeResetOffset := strings.ToLower(strings.TrimSpace(getEnv("KAFKA_CONSUME_RESET_OFFSET", "")))
	switch consumeResetOffset {
	case "", "earliest", "latest":
	default:
		slog.Warn("Invalid KAFKA_CONSUME_RESET_OFFSET value, leaving the client default in place",
			"value", consumeResetOffset, "valid", "earliest|latest")
		consumeResetOffset = ""
	}

	autoCommitStr := getEnv("KAFKA_AUTO_COMMIT", "false")
	kafkaAutoCommit, err := strconv.ParseBool(autoCommitStr)
	if err != nil {
		slog.Warn("Invalid KAFKA_AUTO_COMMIT value, using default false", "value", autoCommitStr)
		kafkaAutoCommit = false
	}

	// HTTP Port
	httpPortStr := getEnv("MCP_HTTP_PORT", "8080")
	httpPort, err := strconv.Atoi(httpPortStr)
	if err != nil {
		slog.Warn("Invalid MCP_HTTP_PORT value, using default 8080", "value", httpPortStr)
		httpPort = 8080
	}

	// OAuth Configuration
	oauthEnabledStr := getEnv("OAUTH_ENABLED", "false")
	oauthEnabled, err := strconv.ParseBool(oauthEnabledStr)
	if err != nil {
		slog.Warn("Invalid OAUTH_ENABLED value, using default false", "value", oauthEnabledStr)
		oauthEnabled = false
	}
	oauthMode := getEnv("OAUTH_MODE", "native")
	oauthProvider := getEnv("OAUTH_PROVIDER", "okta")
	oauthServerURL := getEnv("OAUTH_SERVER_URL", "")

	// OIDC Configuration
	oidcIssuer := getEnv("OIDC_ISSUER", "")
	oidcClientID := getEnv("OIDC_CLIENT_ID", "")
	oidcClientSecret := getEnv("OIDC_CLIENT_SECRET", "")
	oidcAudience := getEnv("OIDC_AUDIENCE", "")

	// Proxy Mode Configuration
	oauthRedirectURIs := getEnv("OAUTH_REDIRECT_URIS", "")
	jwtSecret := getEnv("JWT_SECRET", "")

	return Config{
		KafkaBrokers:       strings.Split(brokers, ","),
		KafkaClientID:      clientID,
		KafkaConsumerGroup: consumerGroup,
		MCPTransport:       mcpTransport,

		SASLMechanism: saslMechanism,
		SASLUser:      saslUser,
		SASLPassword:  saslPassword,

		TLSEnable:             tlsEnable,
		TLSInsecureSkipVerify: tlsInsecureSkipVerify,

		KafkaAutoCommit:         kafkaAutoCommit,
		KafkaMaxPollWaitMs:      kafkaMaxPollWaitMs,
		KafkaConsumeResetOffset: consumeResetOffset,

		HTTPPort: httpPort,

		OAuthEnabled:   oauthEnabled,
		OAuthMode:      oauthMode,
		OAuthProvider:  oauthProvider,
		OAuthServerURL: oauthServerURL,

		OIDCIssuer:       oidcIssuer,
		OIDCClientID:     oidcClientID,
		OIDCClientSecret: oidcClientSecret,
		OIDCAudience:     oidcAudience,

		OAuthRedirectURIs: oauthRedirectURIs,
		JWTSecret:         jwtSecret,
	}
}

// getEnv retrieves an environment variable or returns a default value.
func getEnv(key, fallback string) string {
	if value, exists := os.LookupEnv(key); exists {
		return value
	}
	return fallback
}

// KafkaMaxPollWait is KafkaMaxPollWaitMs as a duration.
func (c Config) KafkaMaxPollWait() time.Duration {
	return time.Duration(c.KafkaMaxPollWaitMs) * time.Millisecond
}
