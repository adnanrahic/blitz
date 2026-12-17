package apache_combined

import (
	"context"
	"errors"
	"regexp"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/observiq/blitz/embed"
	"github.com/observiq/blitz/generator/count"
	"github.com/observiq/blitz/internal/datagen"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.uber.org/zap/zaptest"
)

// mockConsumer implements embed.LogConsumer for testing.
type mockConsumer struct {
	mu         sync.Mutex
	records    []embed.LogRecord
	errors     []error
	consumeErr error
	delay      time.Duration
}

func newMockConsumer() *mockConsumer {
	return &mockConsumer{
		records: make([]embed.LogRecord, 0),
		errors:  make([]error, 0),
	}
}

func (m *mockConsumer) ConsumeLogs(ctx context.Context, records []embed.LogRecord) error {
	if m.delay > 0 {
		select {
		case <-time.After(m.delay):
		case <-ctx.Done():
			return ctx.Err()
		}
	}

	m.mu.Lock()
	defer m.mu.Unlock()

	if m.consumeErr != nil {
		err := m.consumeErr
		m.errors = append(m.errors, err)
		return err
	}

	for i := range records {
		m.records = append(m.records, records[i])
	}
	return nil
}

func (m *mockConsumer) writes() [][]byte {
	m.mu.Lock()
	defer m.mu.Unlock()
	out := make([][]byte, len(m.records))
	for i, rec := range m.records {
		out[i] = []byte(rec.Message)
	}
	return out
}

func (m *mockConsumer) getErrors() []error {
	m.mu.Lock()
	defer m.mu.Unlock()
	return append([]error(nil), m.errors...)
}

func (m *mockConsumer) setConsumeError(err error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.consumeErr = err
}

func TestNew(t *testing.T) {
	logger := zaptest.NewLogger(t)
	workers := 5
	rate := 100 * time.Millisecond

	generator, err := New(logger, workers, rate, newMockConsumer(), embed.NopTelemetry())

	assert.NoError(t, err)
	assert.NotNil(t, generator)
	assert.Equal(t, logger, generator.logger)
	assert.Equal(t, workers, generator.workers)
	assert.Equal(t, rate, generator.rate)
	assert.NotNil(t, generator.stopCh)
	assert.NotNil(t, generator.consumer)
}

func TestNew_NilLogger(t *testing.T) {
	generator, err := New(nil, 5, 100*time.Millisecond, newMockConsumer(), embed.NopTelemetry())

	assert.Error(t, err)
	assert.Nil(t, generator)
	assert.Contains(t, err.Error(), "logger cannot be nil")
}

func TestNew_NilConsumer(t *testing.T) {
	logger := zaptest.NewLogger(t)
	generator, err := New(logger, 5, 100*time.Millisecond, nil, embed.NopTelemetry())

	assert.Error(t, err)
	assert.Nil(t, generator)
	assert.Contains(t, err.Error(), "consumer cannot be nil")
}

func TestNew_InvalidWorkers(t *testing.T) {
	logger := zaptest.NewLogger(t)

	// Test zero workers
	generator, err := New(logger, 0, 100*time.Millisecond, newMockConsumer(), embed.NopTelemetry())
	assert.Error(t, err)
	assert.Nil(t, generator)
	assert.Contains(t, err.Error(), "workers must be 1 or greater")

	// Test negative workers
	generator, err = New(logger, -1, 100*time.Millisecond, newMockConsumer(), embed.NopTelemetry())
	assert.Error(t, err)
	assert.Nil(t, generator)
	assert.Contains(t, err.Error(), "workers must be 1 or greater")
}

func TestApacheCombinedGenerator_Name(t *testing.T) {
	logger := zaptest.NewLogger(t)
	generator, err := New(logger, 1, 100*time.Millisecond, newMockConsumer(), embed.NopTelemetry())
	require.NoError(t, err)
	assert.Equal(t, componentName, generator.Name())
}

// Compile-time assertion: the migrated generator satisfies embed.ProducerModule.
var _ embed.ProducerModule = (*ApacheCombinedLogGenerator)(nil)

func TestApacheCombinedGenerator_Start(t *testing.T) {
	logger := zaptest.NewLogger(t)
	consumer := newMockConsumer()
	generator, err := New(logger, 2, 50*time.Millisecond, consumer, embed.NopTelemetry())
	require.NoError(t, err)

	err = generator.Start(context.Background())
	assert.NoError(t, err)

	// Poll until logs have been generated, then stop.
	require.Eventually(t, func() bool {
		return len(consumer.writes()) > 0
	}, 5*time.Second, 10*time.Millisecond)

	// Stop the generator
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	err = generator.Stop(ctx)
	assert.NoError(t, err)

	// Verify logs were written
	writes := consumer.writes()
	assert.Greater(t, len(writes), 0, "Expected some logs to be written")

	// Verify Combined Log Format - should have referer and user-agent
	combinedPattern := regexp.MustCompile(`^\d+\.\d+\.\d+\.\d+ - - \[.*\] ".*" \d+ \d+ ".*" ".*"$`)
	for _, write := range writes {
		line := string(write)
		assert.True(t, combinedPattern.MatchString(line), "Log should match Combined Log Format: %s", line)
		// Verify it contains referer and user-agent (quoted strings at the end)
		assert.Contains(t, line, `"`, "Log should contain quoted referer and user-agent")
	}
}

func TestApacheCombinedGenerator_Stop_GracefulShutdown(t *testing.T) {
	logger := zaptest.NewLogger(t)
	consumer := newMockConsumer()
	generator, err := New(logger, 3, 10*time.Millisecond, consumer, embed.NopTelemetry())
	require.NoError(t, err)

	err = generator.Start(context.Background())
	require.NoError(t, err)

	// Poll until logs have been generated, then stop.
	require.Eventually(t, func() bool {
		return len(consumer.writes()) > 0
	}, 5*time.Second, 10*time.Millisecond)

	// Stop with context
	ctx, cancel := context.WithTimeout(context.Background(), 1*time.Second)
	defer cancel()

	start := time.Now()
	err = generator.Stop(ctx)
	duration := time.Since(start)

	assert.NoError(t, err)
	assert.Less(t, duration, 500*time.Millisecond, "Stop should complete quickly")

	// Verify some logs were written before stopping
	writes := consumer.writes()
	assert.Greater(t, len(writes), 0, "Expected some logs to be written before stopping")
}

func TestApacheCombinedGenerator_WriteErrors_Backoff(t *testing.T) {
	logger := zaptest.NewLogger(t)
	consumer := newMockConsumer()
	consumer.setConsumeError(errors.New("write failed"))
	generator, err := New(logger, 1, 10*time.Millisecond, consumer, embed.NopTelemetry())
	require.NoError(t, err)

	err = generator.Start(context.Background())
	require.NoError(t, err)

	// Poll until write errors have been recorded, then stop.
	require.Eventually(t, func() bool {
		return len(consumer.getErrors()) > 0
	}, 5*time.Second, 10*time.Millisecond)

	// Stop the generator
	ctx, cancel := context.WithTimeout(context.Background(), 1*time.Second)
	defer cancel()
	err = generator.Stop(ctx)
	assert.NoError(t, err)

	// Verify errors were logged
	errs := consumer.getErrors()
	assert.Greater(t, len(errs), 0, "Expected some write errors")
}

func TestApacheCombinedGenerator_ConcurrentWorkers(t *testing.T) {
	logger := zaptest.NewLogger(t)
	consumer := newMockConsumer()
	generator, err := New(logger, 5, 20*time.Millisecond, consumer, embed.NopTelemetry())
	require.NoError(t, err)

	err = generator.Start(context.Background())
	require.NoError(t, err)

	// Poll until many logs have been written by the workers, then stop.
	require.Eventually(t, func() bool {
		return len(consumer.writes()) > 10
	}, 5*time.Second, 10*time.Millisecond)

	// Stop the generator
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	err = generator.Stop(ctx)
	assert.NoError(t, err)

	// Verify logs were written by multiple workers
	writes := consumer.writes()
	assert.Greater(t, len(writes), 10, "Expected many logs from multiple workers")
}

func TestFormatAsApacheCombined_Structure(t *testing.T) {
	logger := zaptest.NewLogger(t)
	consumer := newMockConsumer()
	generator, err := New(logger, 1, 10*time.Millisecond, consumer, embed.NopTelemetry())
	require.NoError(t, err)

	err = generator.Start(context.Background())
	require.NoError(t, err)

	// Poll until logs have been generated, then stop.
	require.Eventually(t, func() bool {
		return len(consumer.writes()) > 0
	}, 5*time.Second, 10*time.Millisecond)

	ctx, cancel := context.WithTimeout(context.Background(), 1*time.Second)
	defer cancel()
	err = generator.Stop(ctx)
	assert.NoError(t, err)

	writes := consumer.writes()
	require.Greater(t, len(writes), 0)

	// Verify Combined Log Format structure
	line := string(writes[0])
	parts := strings.Fields(line)
	assert.GreaterOrEqual(t, len(parts), 9, "Combined Log Format should have at least 9 fields")

	// Verify IP address format
	ipPattern := regexp.MustCompile(`^\d+\.\d+\.\d+\.\d+$`)
	assert.True(t, ipPattern.MatchString(parts[0]), "First field should be IP address")

	// Verify request is quoted
	assert.True(t, strings.Contains(line, `"`), "Request should be quoted")
	// Verify referer and user-agent are quoted
	quotedFields := strings.Count(line, `"`)
	assert.GreaterOrEqual(t, quotedFields, 3, "Should have at least 3 quoted fields (request, referer, user-agent)")
}

func TestFormatAsApacheCombined_ParseFunc(t *testing.T) {
	logger := zaptest.NewLogger(t)
	consumer := newMockConsumer()
	generator, err := New(logger, 1, 10*time.Millisecond, consumer, embed.NopTelemetry())
	require.NoError(t, err)

	err = generator.Start(context.Background())
	require.NoError(t, err)

	// Poll until logs have been generated, then stop.
	require.Eventually(t, func() bool {
		return len(consumer.writes()) > 0
	}, 5*time.Second, 10*time.Millisecond)

	ctx, cancel := context.WithTimeout(context.Background(), 1*time.Second)
	defer cancel()
	err = generator.Stop(ctx)
	assert.NoError(t, err)

	writes := consumer.writes()
	require.Greater(t, len(writes), 0)

	// Test that we can parse it (basic validation)
	line := string(writes[0])
	parts := strings.Fields(line)
	assert.GreaterOrEqual(t, len(parts), 9, "Combined Log Format should have enough fields to parse")
}

// The parsed map is what structured outputs such as OTLP send as the log
// body, so every field has to hold the value its name says. The timestamp and
// the three quoted fields all contain spaces, which a whitespace split
// spreads across the fields after them.
func TestParseApacheCombined(t *testing.T) {
	line := `203.0.113.7 - alice [17/Dec/2026:19:07:29 +0100] "POST /api/v1/login?next=%2Fhome HTTP/1.1" 401 1532 "https://example.com/sign in" "Mozilla/5.0 (X11; Linux x86_64) Chrome/120.0.0.0"`

	parsed, err := parseApacheCombined(line)
	require.NoError(t, err)

	assert.Equal(t, map[string]any{
		"remote_host": "203.0.113.7",
		"identity":    "-",
		"user_id":     "alice",
		"timestamp":   "17/Dec/2026:19:07:29 +0100",
		"request":     "POST /api/v1/login?next=%2Fhome HTTP/1.1",
		"status_code": "401",
		"size":        "1532",
		"referer":     "https://example.com/sign in",
		"user_agent":  "Mozilla/5.0 (X11; Linux x86_64) Chrome/120.0.0.0",
	}, parsed)
}

func TestParseApacheCombined_Invalid(t *testing.T) {
	_, err := parseApacheCombined("not an access log line")
	assert.Error(t, err)
}

// Every generated record must parse into a request line and a numeric status.
func TestFormatAsApacheCombined_ParsedFields(t *testing.T) {
	logger := zaptest.NewLogger(t)
	consumer := newMockConsumer()
	generator, err := New(logger, 1, 10*time.Millisecond, consumer, embed.NopTelemetry())
	require.NoError(t, err)

	require.NoError(t, generator.Start(context.Background()))
	require.Eventually(t, func() bool {
		return len(consumer.writes()) >= 20
	}, 5*time.Second, 10*time.Millisecond)

	ctx, cancel := context.WithTimeout(context.Background(), 1*time.Second)
	defer cancel()
	assert.NoError(t, generator.Stop(ctx))

	consumer.mu.Lock()
	records := append([]embed.LogRecord(nil), consumer.records...)
	consumer.mu.Unlock()

	requestPattern := regexp.MustCompile(`^[A-Z]+ \S+ HTTP/\d(\.\d)?$`)
	statusPattern := regexp.MustCompile(`^\d{3}$`)
	for _, rec := range records {
		require.NotNil(t, rec.ParseFunc)
		parsed, err := rec.ParseFunc(rec.Message)
		require.NoError(t, err, rec.Message)
		assert.Regexp(t, requestPattern, parsed["request"], rec.Message)
		assert.Regexp(t, statusPattern, parsed["status_code"], rec.Message)
	}
}

// discardConsumer implements embed.LogConsumer for benchmarking — discards all data
type discardConsumer struct{}

func (d *discardConsumer) ConsumeLogs(_ context.Context, _ []embed.LogRecord) error {
	return nil
}

func TestApacheCombinedLogGenerator_SetCountTracker(t *testing.T) {
	logger := zaptest.NewLogger(t)
	gen, err := New(logger, 1, 50*time.Millisecond, newMockConsumer(), embed.NopTelemetry())
	require.NoError(t, err)

	assert.Nil(t, gen.tracker, "tracker should be nil initially")

	tracker := count.NewTracker(10)
	gen.SetCountTracker(tracker)
	assert.Equal(t, tracker, gen.tracker)
}

func TestApacheCombinedLogGenerator_CountLimited(t *testing.T) {
	logger := zaptest.NewLogger(t)
	consumer := newMockConsumer()

	gen, err := New(logger, 2, 10*time.Millisecond, consumer, embed.NopTelemetry())
	require.NoError(t, err)

	tracker := count.NewTracker(5)
	gen.SetCountTracker(tracker)

	err = gen.Start(context.Background())
	require.NoError(t, err)

	select {
	case <-tracker.Done():
	case <-time.After(5 * time.Second):
		t.Fatal("tracker should have been exhausted")
	}

	// Poll until all 5 writes have landed (the tracker caps at 5, so it will not
	// exceed), then stop.
	require.Eventually(t, func() bool {
		return len(consumer.writes()) == 5
	}, 5*time.Second, 10*time.Millisecond)

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	err = gen.Stop(ctx)
	require.NoError(t, err)

	writes := consumer.writes()
	assert.Equal(t, 5, len(writes), "Expected exactly 5 logs with count tracker")
}

func BenchmarkApacheCombinedGenerator(b *testing.B) {
	logger := zaptest.NewLogger(b)
	consumer := &discardConsumer{}
	generator, err := New(logger, 1, 1*time.Millisecond, consumer, embed.NopTelemetry())
	require.NoError(b, err)

	err = generator.Start(context.Background())
	require.NoError(b, err)

	b.ResetTimer()
	time.Sleep(time.Duration(b.N) * time.Millisecond)

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	_ = generator.Stop(ctx)
}

func TestSetHostIdentity(t *testing.T) {
	logger := zaptest.NewLogger(t)
	gen, err := New(logger, 1, 100*time.Millisecond, newMockConsumer(), embed.NopTelemetry())
	require.NoError(t, err)

	gen.SetHostIdentity(&datagen.SystemIdentity{
		Hostname: "IDENTITY-HOST",
		OSInfo:   datagen.OSInfo{Type: datagen.OSLinux},
	})
	assert.Equal(t, "IDENTITY-HOST", gen.static.Record()["host.name"])

	gen.SetHostIdentity(nil)
	assert.NotEmpty(t, gen.static.Record()["host.name"])
}
