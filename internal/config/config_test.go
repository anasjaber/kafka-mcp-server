package config

import (
	"os"
	"testing"
)

func TestLoadConfig(t *testing.T) {
	// Set environment variables for testing
	originalBrokers := os.Getenv("KAFKA_BROKERS")
	originalClientID := os.Getenv("KAFKA_CLIENT_ID")
	originalTransport := os.Getenv("MCP_TRANSPORT")
	originalSASLMech := os.Getenv("KAFKA_SASL_MECHANISM")
	originalSASLUser := os.Getenv("KAFKA_SASL_USER")
	originalSASLPass := os.Getenv("KAFKA_SASL_PASSWORD")
	originalTLSEnable := os.Getenv("KAFKA_TLS_ENABLE")
	originalTLSInsecure := os.Getenv("KAFKA_TLS_INSECURE_SKIP_VERIFY")

	defer func() {
		// Restore original environment variables
		if err := os.Setenv("KAFKA_BROKERS", originalBrokers); err != nil {
			t.Logf("Failed to restore KAFKA_BROKERS: %v", err)
		}
		if err := os.Setenv("KAFKA_CLIENT_ID", originalClientID); err != nil {
			t.Logf("Failed to restore KAFKA_CLIENT_ID: %v", err)
		}
		if err := os.Setenv("MCP_TRANSPORT", originalTransport); err != nil {
			t.Logf("Failed to restore MCP_TRANSPORT: %v", err)
		}
		if err := os.Setenv("KAFKA_SASL_MECHANISM", originalSASLMech); err != nil {
			t.Logf("Failed to restore KAFKA_SASL_MECHANISM: %v", err)
		}
		if err := os.Setenv("KAFKA_SASL_USER", originalSASLUser); err != nil {
			t.Logf("Failed to restore KAFKA_SASL_USER: %v", err)
		}
		if err := os.Setenv("KAFKA_SASL_PASSWORD", originalSASLPass); err != nil {
			t.Logf("Failed to restore KAFKA_SASL_PASSWORD: %v", err)
		}
		if err := os.Setenv("KAFKA_TLS_ENABLE", originalTLSEnable); err != nil {
			t.Logf("Failed to restore KAFKA_TLS_ENABLE: %v", err)
		}
		if err := os.Setenv("KAFKA_TLS_INSECURE_SKIP_VERIFY", originalTLSInsecure); err != nil {
			t.Logf("Failed to restore KAFKA_TLS_INSECURE_SKIP_VERIFY: %v", err)
		}
	}()

	if err := os.Setenv("KAFKA_BROKERS", "test-broker1:9092,test-broker2:9092"); err != nil {
		t.Fatalf("Failed to set KAFKA_BROKERS: %v", err)
	}
	if err := os.Setenv("KAFKA_CLIENT_ID", "test-client"); err != nil {
		t.Fatalf("Failed to set KAFKA_CLIENT_ID: %v", err)
	}
	if err := os.Setenv("MCP_TRANSPORT", "stdio"); err != nil {
		t.Fatalf("Failed to set MCP_TRANSPORT: %v", err)
	}
	if err := os.Setenv("KAFKA_SASL_MECHANISM", "plain"); err != nil {
		t.Fatalf("Failed to set KAFKA_SASL_MECHANISM: %v", err)
	}
	if err := os.Setenv("KAFKA_SASL_USER", "testuser"); err != nil {
		t.Fatalf("Failed to set KAFKA_SASL_USER: %v", err)
	}
	if err := os.Setenv("KAFKA_SASL_PASSWORD", "testpass"); err != nil {
		t.Fatalf("Failed to set KAFKA_SASL_PASSWORD: %v", err)
	}
	if err := os.Setenv("KAFKA_TLS_ENABLE", "true"); err != nil {
		t.Fatalf("Failed to set KAFKA_TLS_ENABLE: %v", err)
	}
	if err := os.Setenv("KAFKA_TLS_INSECURE_SKIP_VERIFY", "true"); err != nil {
		t.Fatalf("Failed to set KAFKA_TLS_INSECURE_SKIP_VERIFY: %v", err)
	}

	cfg := LoadConfig()

	if len(cfg.KafkaBrokers) != 2 || cfg.KafkaBrokers[0] != "test-broker1:9092" || cfg.KafkaBrokers[1] != "test-broker2:9092" {
		t.Errorf("Expected KafkaBrokers [test-broker1:9092 test-broker2:9092], got %v", cfg.KafkaBrokers)
	}
	if cfg.KafkaClientID != "test-client" {
		t.Errorf("Expected KafkaClientID test-client, got %s", cfg.KafkaClientID)
	}
	if cfg.MCPTransport != "stdio" {
		t.Errorf("Expected MCPTransport stdio, got %s", cfg.MCPTransport)
	}
	if cfg.SASLMechanism != "plain" {
		t.Errorf("Expected SASLMechanism plain, got %s", cfg.SASLMechanism)
	}
	if cfg.SASLUser != "testuser" {
		t.Errorf("Expected SASLUser testuser, got %s", cfg.SASLUser)
	}
	if cfg.SASLPassword != "testpass" {
		t.Errorf("Expected SASLPassword testpass, got %s", cfg.SASLPassword)
	}
	if !cfg.TLSEnable {
		t.Errorf("Expected TLSEnable true, got %v", cfg.TLSEnable)
	}
	if !cfg.TLSInsecureSkipVerify {
		t.Errorf("Expected TLSInsecureSkipVerify true, got %v", cfg.TLSInsecureSkipVerify)
	}
}

func TestLoadConfigDefaults(t *testing.T) {
	// Clear environment variables to test defaults
	if err := os.Unsetenv("KAFKA_BROKERS"); err != nil {
		t.Logf("Failed to unset KAFKA_BROKERS: %v", err)
	}
	if err := os.Unsetenv("KAFKA_CLIENT_ID"); err != nil {
		t.Logf("Failed to unset KAFKA_CLIENT_ID: %v", err)
	}
	if err := os.Unsetenv("MCP_TRANSPORT"); err != nil {
		t.Logf("Failed to unset MCP_TRANSPORT: %v", err)
	}
	if err := os.Unsetenv("KAFKA_SASL_MECHANISM"); err != nil {
		t.Logf("Failed to unset KAFKA_SASL_MECHANISM: %v", err)
	}
	if err := os.Unsetenv("KAFKA_TLS_ENABLE"); err != nil {
		t.Logf("Failed to unset KAFKA_TLS_ENABLE: %v", err)
	}
	if err := os.Unsetenv("KAFKA_TLS_INSECURE_SKIP_VERIFY"); err != nil {
		t.Logf("Failed to unset KAFKA_TLS_INSECURE_SKIP_VERIFY: %v", err)
	}
	if err := os.Unsetenv("KAFKA_AUTO_COMMIT"); err != nil {
		t.Logf("Failed to unset KAFKA_AUTO_COMMIT: %v", err)
	}

	cfg := LoadConfig()

	if len(cfg.KafkaBrokers) != 1 || cfg.KafkaBrokers[0] != "localhost:9092" {
		t.Errorf("Expected default KafkaBrokers [localhost:9092], got %v", cfg.KafkaBrokers)
	}
	if cfg.KafkaClientID != "kafka-mcp-server" {
		t.Errorf("Expected default KafkaClientID kafka-mcp-server, got %s", cfg.KafkaClientID)
	}
	if cfg.MCPTransport != "stdio" {
		t.Errorf("Expected default MCPTransport stdio, got %s", cfg.MCPTransport)
	}
	if cfg.SASLMechanism != "" {
		t.Errorf("Expected default SASLMechanism \"\", got %s", cfg.SASLMechanism)
	}
	if cfg.TLSEnable {
		t.Errorf("Expected default TLSEnable false, got %v", cfg.TLSEnable)
	}
	if cfg.TLSInsecureSkipVerify {
		t.Errorf("Expected default TLSInsecureSkipVerify false, got %v", cfg.TLSInsecureSkipVerify)
	}
	if cfg.HTTPPort != 8080 {
		t.Errorf("Expected default HTTPPort 8080, got %d", cfg.HTTPPort)
	}
	if cfg.OAuthEnabled {
		t.Errorf("Expected default OAuthEnabled false, got %v", cfg.OAuthEnabled)
	}
	if cfg.OAuthMode != "native" {
		t.Errorf("Expected default OAuthMode native, got %s", cfg.OAuthMode)
	}
	if cfg.OAuthProvider != "okta" {
		t.Errorf("Expected default OAuthProvider okta, got %s", cfg.OAuthProvider)
	}
	if cfg.KafkaAutoCommit {
		t.Errorf("Expected default KafkaAutoCommit false, got %v", cfg.KafkaAutoCommit)
	}
}

// TestLoadConfig_AutoCommit pins the default to false. NewClient has always
// passed kgo.DisableAutoCommit() unconditionally, so this server has never
// committed offsets; defaulting to true would silently start committing at poll
// time for every existing deployment. A typo must not enable it either.
func TestLoadConfig_AutoCommit(t *testing.T) {
	tests := []struct {
		name     string
		value    string
		set      bool
		expected bool
	}{
		{name: "Unset defaults to false", set: false, expected: false},
		{name: "Explicit false", value: "false", set: true, expected: false},
		{name: "Explicit true", value: "true", set: true, expected: true},
		{name: "Zero means false", value: "0", set: true, expected: false},
		{name: "One means true", value: "1", set: true, expected: true},
		{name: "Invalid value falls back to false", value: "maybe", set: true, expected: false},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			os.Clearenv()
			defer os.Clearenv()
			if tt.set {
				_ = os.Setenv("KAFKA_AUTO_COMMIT", tt.value)
			}

			cfg := LoadConfig()

			if cfg.KafkaAutoCommit != tt.expected {
				t.Errorf("Expected KafkaAutoCommit %v, got %v", tt.expected, cfg.KafkaAutoCommit)
			}
		})
	}
}

func TestLoadConfig_OAuthNativeMode(t *testing.T) {
	os.Clearenv()
	_ = os.Setenv("OAUTH_ENABLED", "true")
	_ = os.Setenv("OAUTH_MODE", "native")
	_ = os.Setenv("OAUTH_PROVIDER", "okta")
	_ = os.Setenv("OAUTH_SERVER_URL", "https://localhost:8080")
	_ = os.Setenv("OIDC_ISSUER", "https://company.okta.com")
	_ = os.Setenv("OIDC_AUDIENCE", "api://mcp-server")
	defer os.Clearenv()

	cfg := LoadConfig()

	if !cfg.OAuthEnabled {
		t.Errorf("Expected OAuthEnabled true, got %v", cfg.OAuthEnabled)
	}
	if cfg.OAuthMode != "native" {
		t.Errorf("Expected OAuthMode native, got %s", cfg.OAuthMode)
	}
	if cfg.OAuthProvider != "okta" {
		t.Errorf("Expected OAuthProvider okta, got %s", cfg.OAuthProvider)
	}
	if cfg.OAuthServerURL != "https://localhost:8080" {
		t.Errorf("Expected OAuthServerURL https://localhost:8080, got %s", cfg.OAuthServerURL)
	}
	if cfg.OIDCIssuer != "https://company.okta.com" {
		t.Errorf("Expected OIDCIssuer https://company.okta.com, got %s", cfg.OIDCIssuer)
	}
	if cfg.OIDCAudience != "api://mcp-server" {
		t.Errorf("Expected OIDCAudience api://mcp-server, got %s", cfg.OIDCAudience)
	}
	if cfg.OIDCClientID != "" {
		t.Errorf("Expected OIDCClientID empty in native mode, got %s", cfg.OIDCClientID)
	}
}

func TestLoadConfig_OAuthProxyMode(t *testing.T) {
	os.Clearenv()
	_ = os.Setenv("OAUTH_ENABLED", "true")
	_ = os.Setenv("OAUTH_MODE", "proxy")
	_ = os.Setenv("OAUTH_PROVIDER", "google")
	_ = os.Setenv("OIDC_CLIENT_ID", "client-id")
	_ = os.Setenv("OIDC_CLIENT_SECRET", "client-secret")
	_ = os.Setenv("OAUTH_REDIRECT_URIS", "http://localhost:8080/callback")
	_ = os.Setenv("JWT_SECRET", "super-secret-key")
	defer os.Clearenv()

	cfg := LoadConfig()

	if cfg.OAuthMode != "proxy" {
		t.Errorf("Expected OAuthMode proxy, got %s", cfg.OAuthMode)
	}
	if cfg.OAuthProvider != "google" {
		t.Errorf("Expected OAuthProvider google, got %s", cfg.OAuthProvider)
	}
	if cfg.OIDCClientID != "client-id" {
		t.Errorf("Expected OIDCClientID client-id, got %s", cfg.OIDCClientID)
	}
	if cfg.OIDCClientSecret != "client-secret" {
		t.Errorf("Expected OIDCClientSecret client-secret, got %s", cfg.OIDCClientSecret)
	}
	if cfg.OAuthRedirectURIs != "http://localhost:8080/callback" {
		t.Errorf("Expected OAuthRedirectURIs http://localhost:8080/callback, got %s", cfg.OAuthRedirectURIs)
	}
	if cfg.JWTSecret != "super-secret-key" {
		t.Errorf("Expected JWTSecret super-secret-key, got %s", cfg.JWTSecret)
	}
}

func TestLoadConfig_HTTPPortCustom(t *testing.T) {
	os.Clearenv()
	_ = os.Setenv("MCP_HTTP_PORT", "9090")
	defer os.Clearenv()

	cfg := LoadConfig()

	if cfg.HTTPPort != 9090 {
		t.Errorf("Expected HTTPPort 9090, got %d", cfg.HTTPPort)
	}
}

func TestLoadConfig_HTTPPortInvalid(t *testing.T) {
	os.Clearenv()
	_ = os.Setenv("MCP_HTTP_PORT", "invalid")
	defer os.Clearenv()

	cfg := LoadConfig()

	if cfg.HTTPPort != 8080 {
		t.Errorf("Expected HTTPPort to fallback to 8080, got %d", cfg.HTTPPort)
	}
}

// TestLoadConfig_ConsumerGroupDefaultsToClientID pins the backwards-compatible
// fallback. The group ID used to BE the client ID, so a deployment that sets
// only KAFKA_CLIENT_ID must keep joining exactly the same group it always has.
func TestLoadConfig_ConsumerGroupDefaultsToClientID(t *testing.T) {
	os.Clearenv()
	_ = os.Setenv("KAFKA_CLIENT_ID", "my-client")
	defer os.Clearenv()

	cfg := LoadConfig()

	if cfg.KafkaConsumerGroup != "my-client" {
		t.Errorf("Expected consumer group to fall back to the client ID \"my-client\", got %q", cfg.KafkaConsumerGroup)
	}
}

// TestLoadConfig_ConsumerGroupSeparateFromClientID covers the reason the
// setting exists: with one knob feeding both, two deployments left on the
// default client ID silently joined one group and split the partitions, each
// seeing only half the messages.
func TestLoadConfig_ConsumerGroupSeparateFromClientID(t *testing.T) {
	os.Clearenv()
	_ = os.Setenv("KAFKA_CLIENT_ID", "my-client")
	_ = os.Setenv("KAFKA_CONSUMER_GROUP", "my-group")
	defer os.Clearenv()

	cfg := LoadConfig()

	if cfg.KafkaConsumerGroup != "my-group" {
		t.Errorf("Expected consumer group \"my-group\", got %q", cfg.KafkaConsumerGroup)
	}
	if cfg.KafkaClientID != "my-client" {
		t.Errorf("Expected client ID \"my-client\", got %q", cfg.KafkaClientID)
	}
}

// TestLoadConfig_ConsumerGroupBlank guards the empty-string case: an env var
// that is set but blank is "not configured", not "join the group named \"\"".
func TestLoadConfig_ConsumerGroupBlank(t *testing.T) {
	os.Clearenv()
	_ = os.Setenv("KAFKA_CLIENT_ID", "my-client")
	_ = os.Setenv("KAFKA_CONSUMER_GROUP", "")
	defer os.Clearenv()

	cfg := LoadConfig()

	if cfg.KafkaConsumerGroup != "my-client" {
		t.Errorf("Expected a blank consumer group to fall back to the client ID, got %q", cfg.KafkaConsumerGroup)
	}
}

// TestLoadConfig_ConsumeResetOffset covers the setting that decides where a
// group with no committed offsets starts reading. Getting it wrong is
// invisible rather than loud: the consumer parks at the tail and returns an
// empty batch with no error, which reads as "the topic is empty" while a full
// backlog sits behind it.
func TestLoadConfig_ConsumeResetOffset(t *testing.T) {
	cases := []struct {
		name string
		env  string
		want string
	}{
		{"unset leaves the client default in place", "", ""},
		{"earliest", "earliest", "earliest"},
		{"latest", "latest", "latest"},
		{"case and padding are normalised", "  EARLIEST  ", "earliest"},
		{"an unrecognised value must not pick a side", "beginning", ""},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			os.Clearenv()
			if tc.env != "" {
				_ = os.Setenv("KAFKA_CONSUME_RESET_OFFSET", tc.env)
			}
			defer os.Clearenv()

			if got := LoadConfig().KafkaConsumeResetOffset; got != tc.want {
				t.Errorf("KAFKA_CONSUME_RESET_OFFSET=%q: expected %q, got %q", tc.env, tc.want, got)
			}
		})
	}
}
