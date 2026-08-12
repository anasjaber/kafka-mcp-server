package mcp

import (
	"math"
	"strings"
	"testing"

	"github.com/tuannvm/kafka-mcp-server/internal/config"
)

// manualCommitConfig is a config with auto-commit off, i.e. the only mode in
// which commit_offsets is allowed to run.
func manualCommitConfig() config.Config {
	return config.Config{KafkaAutoCommit: false}
}

// TestParseCommitOffsets_AutoCommitEnabled covers the guard: calling
// commit_offsets while the server auto-commits means the caller believes it
// controls commits when it does not, so the call must fail loudly.
func TestParseCommitOffsets_AutoCommitEnabled(t *testing.T) {
	cfg := config.Config{KafkaAutoCommit: true}
	args := map[string]any{
		"offsets": []any{
			map[string]any{"topic": "orders", "partition": float64(0), "offset": float64(41)},
		},
	}

	offsets, err := parseCommitOffsets(cfg, args)

	if err == nil {
		t.Fatal("Expected an error when KAFKA_AUTO_COMMIT is true, got nil")
	}
	if offsets != nil {
		t.Errorf("Expected nil offsets when auto-commit is enabled, got %v", offsets)
	}
	if !strings.Contains(err.Error(), "KAFKA_AUTO_COMMIT") {
		t.Errorf("Expected the error to name KAFKA_AUTO_COMMIT, got: %v", err)
	}
}

func TestParseCommitOffsets_Valid(t *testing.T) {
	args := map[string]any{
		"offsets": []any{
			map[string]any{"topic": "orders", "partition": float64(2), "offset": float64(41)},
			map[string]any{"topic": "events", "partition": float64(0), "offset": float64(0)},
		},
	}

	offsets, err := parseCommitOffsets(manualCommitConfig(), args)
	if err != nil {
		t.Fatalf("Expected no error, got: %v", err)
	}
	if len(offsets) != 2 {
		t.Fatalf("Expected 2 offsets, got %d", len(offsets))
	}
	if offsets[0].Topic != "orders" || offsets[0].Partition != 2 || offsets[0].Offset != 41 {
		t.Errorf("Unexpected first offset: %+v", offsets[0])
	}
	if offsets[1].Topic != "events" || offsets[1].Partition != 0 || offsets[1].Offset != 0 {
		t.Errorf("Unexpected second offset: %+v", offsets[1])
	}
}

func TestParseCommitOffsets_MalformedInput(t *testing.T) {
	tests := []struct {
		name string
		args map[string]any
	}{
		{
			name: "Missing offsets parameter",
			args: map[string]any{},
		},
		{
			name: "Offsets is not an array",
			args: map[string]any{"offsets": "orders"},
		},
		{
			name: "Empty offsets array",
			args: map[string]any{"offsets": []any{}},
		},
		{
			name: "Element is not an object",
			args: map[string]any{"offsets": []any{"orders:0:41"}},
		},
		{
			name: "Missing topic",
			args: map[string]any{"offsets": []any{
				map[string]any{"partition": float64(0), "offset": float64(41)},
			}},
		},
		{
			name: "Empty topic",
			args: map[string]any{"offsets": []any{
				map[string]any{"topic": "", "partition": float64(0), "offset": float64(41)},
			}},
		},
		{
			name: "Topic is not a string",
			args: map[string]any{"offsets": []any{
				map[string]any{"topic": float64(1), "partition": float64(0), "offset": float64(41)},
			}},
		},
		{
			name: "Missing partition",
			args: map[string]any{"offsets": []any{
				map[string]any{"topic": "orders", "offset": float64(41)},
			}},
		},
		{
			name: "Partition is not a number",
			args: map[string]any{"offsets": []any{
				map[string]any{"topic": "orders", "partition": "0", "offset": float64(41)},
			}},
		},
		{
			name: "Partition is negative",
			args: map[string]any{"offsets": []any{
				map[string]any{"topic": "orders", "partition": float64(-1), "offset": float64(41)},
			}},
		},
		{
			name: "Partition is fractional",
			args: map[string]any{"offsets": []any{
				map[string]any{"topic": "orders", "partition": 0.5, "offset": float64(41)},
			}},
		},
		{
			name: "Partition exceeds int32",
			args: map[string]any{"offsets": []any{
				map[string]any{"topic": "orders", "partition": float64(1 << 40), "offset": float64(41)},
			}},
		},
		{
			name: "Missing offset",
			args: map[string]any{"offsets": []any{
				map[string]any{"topic": "orders", "partition": float64(0)},
			}},
		},
		{
			name: "Offset is not a number",
			args: map[string]any{"offsets": []any{
				map[string]any{"topic": "orders", "partition": float64(0), "offset": true},
			}},
		},
		{
			name: "Offset is negative",
			args: map[string]any{"offsets": []any{
				map[string]any{"topic": "orders", "partition": float64(0), "offset": float64(-1)},
			}},
		},
		{
			name: "Offset overflows int64",
			args: map[string]any{"offsets": []any{
				map[string]any{"topic": "orders", "partition": float64(0), "offset": math.MaxFloat64},
			}},
		},
		{
			name: "Offset is not finite",
			args: map[string]any{"offsets": []any{
				map[string]any{"topic": "orders", "partition": float64(0), "offset": math.Inf(1)},
			}},
		},
		{
			name: "Offset is fractional",
			args: map[string]any{"offsets": []any{
				map[string]any{"topic": "orders", "partition": float64(0), "offset": 41.5},
			}},
		},
		{
			name: "Second element is malformed",
			args: map[string]any{"offsets": []any{
				map[string]any{"topic": "orders", "partition": float64(0), "offset": float64(41)},
				map[string]any{"topic": "orders", "partition": float64(1)},
			}},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			offsets, err := parseCommitOffsets(manualCommitConfig(), tt.args)
			if err == nil {
				t.Fatalf("Expected an error for malformed input, got offsets: %v", offsets)
			}
			if offsets != nil {
				t.Errorf("Expected nil offsets on error, got %v", offsets)
			}
		})
	}
}
