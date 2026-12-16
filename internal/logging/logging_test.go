package logging //nolint:testpackage

import (
	"context"
	"log/slog"
	"testing"

	"github.com/alecthomas/assert/v2"
	"github.com/alecthomas/hcl/v2"
)

func TestParseLevel(t *testing.T) {
	tests := []struct {
		name      string
		input     string
		want      slog.Level
		wantError bool
	}{
		{name: "Debug", input: "debug", want: slog.LevelDebug},
		{name: "Info", input: "info", want: slog.LevelInfo},
		{name: "Warn", input: "warn", want: slog.LevelWarn},
		{name: "Error", input: "error", want: slog.LevelError},
		{name: "CaseInsensitive", input: "DEBUG", want: slog.LevelDebug},
		{name: "Empty", input: "", want: slog.LevelInfo},
		{name: "Invalid", input: "bogus", wantError: true},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got, err := parseLevel(tt.input)
			if tt.wantError {
				assert.Error(t, err)
				return
			}
			assert.NoError(t, err)
			assert.Equal(t, tt.want, got)
		})
	}
}

// TestConfigLevelDefaultFromHCL proves a string Level lets alecthomas/hcl v2.6.0 apply `default:"info"`.
//
// A typed slog.Level can't receive it. Omitting the "log" block, as HydratedImplicitBlocks does for cachewd,
// hits this same path.
func TestConfigLevelDefaultFromHCL(t *testing.T) {
	var cfg Config
	assert.NoError(t, hcl.Unmarshal([]byte(``), &cfg))
	assert.Equal(t, "info", cfg.Level)

	logger, ctx, err := Configure(context.Background(), cfg)
	assert.NoError(t, err)
	assert.NotZero(t, logger)
	assert.NotZero(t, ctx)
	assert.Equal(t, slog.LevelInfo, GetLevel())
}

// TestConfigNonStringLevelDoesNotPanic proves a non-string level is a decode error, not a panic in hcl's JSON fallback.
func TestConfigNonStringLevelDoesNotPanic(t *testing.T) {
	var cfg Config
	assert.Error(t, hcl.Unmarshal([]byte(`level = 4`), &cfg))
}

// TestConfigureInvalidLevel proves an unrecognised level string is a clean error from Configure, not a panic.
func TestConfigureInvalidLevel(t *testing.T) {
	var cfg Config
	assert.NoError(t, hcl.Unmarshal([]byte(`level = "bogus"`), &cfg))

	_, _, err := Configure(context.Background(), cfg)
	assert.Error(t, err)
}

// TestConfigureZeroValueLevel proves a bare Config{}, which bypasses HCL decoding, still yields LevelInfo.
func TestConfigureZeroValueLevel(t *testing.T) {
	_, ctx, err := Configure(context.Background(), Config{})
	assert.NoError(t, err)
	assert.Equal(t, slog.LevelInfo, GetLevel())
	assert.NotZero(t, FromContext(ctx))
}

func TestConfigureValidLevels(t *testing.T) {
	tests := []struct {
		name  string
		level string
		want  slog.Level
	}{
		{name: "Debug", level: "debug", want: slog.LevelDebug},
		{name: "Info", level: "info", want: slog.LevelInfo},
		{name: "Warn", level: "warn", want: slog.LevelWarn},
		{name: "Error", level: "error", want: slog.LevelError},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			_, _, err := Configure(context.Background(), Config{Level: tt.level})
			assert.NoError(t, err)
			assert.Equal(t, tt.want, GetLevel())
		})
	}
}
