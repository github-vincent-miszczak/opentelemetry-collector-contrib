// Copyright The OpenTelemetry Authors
// SPDX-License-Identifier: Apache-2.0

package kafkareceiver // import "github.com/open-telemetry/opentelemetry-collector-contrib/receiver/kafkareceiver"

import (
	"context"
	"errors"
	"iter"
	"runtime"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"github.com/twmb/franz-go/pkg/kadm"
	"github.com/twmb/franz-go/pkg/kfake"
	"github.com/twmb/franz-go/pkg/kgo"
	"go.opentelemetry.io/collector/component"
	"go.opentelemetry.io/collector/component/componenttest"
	"go.opentelemetry.io/collector/config/configretry"
	"go.opentelemetry.io/collector/consumer/consumererror"
	"go.opentelemetry.io/collector/pdata/ptrace"
	"go.opentelemetry.io/collector/pdata/testdata"
	"go.opentelemetry.io/collector/receiver/receiverhelper"
	"go.opentelemetry.io/otel/attribute"
	"go.uber.org/zap/zapcore"

	"github.com/open-telemetry/opentelemetry-collector-contrib/internal/kafka/kafkatest"
	"github.com/open-telemetry/opentelemetry-collector-contrib/pkg/kafka/configkafka"
	"github.com/open-telemetry/opentelemetry-collector-contrib/receiver/kafkareceiver/internal/metadata"
)

func TestConsumerShutdownConsuming(t *testing.T) {
	type tCfg struct {
		mark        MessageMarking
		backOff     configretry.BackOffConfig
		returnError bool
	}
	type assertions struct {
		firstBatchProcessedCount  int64
		secondBatchProcessedCount int64
		committedOffset           int64
	}
	type testCase struct {
		name       string
		testConfig tCfg
		want       assertions
	}
	testCases := []testCase{
		{
			name:       "BackOff default marking",
			testConfig: tCfg{MessageMarking{}, configretry.NewDefaultBackOffConfig(), false},
			want: assertions{
				firstBatchProcessedCount:  2,
				secondBatchProcessedCount: 4,
				committedOffset:           4,
			},
		},
		{
			name:       "NoBackoff default marking",
			testConfig: tCfg{MessageMarking{}, configretry.BackOffConfig{Enabled: false}, false},
			want: assertions{
				firstBatchProcessedCount:  2,
				secondBatchProcessedCount: 4,
				committedOffset:           4,
			},
		},
		{
			name:       "BackOff default marking with error",
			testConfig: tCfg{MessageMarking{}, configretry.NewDefaultBackOffConfig(), true},
			want: assertions{
				firstBatchProcessedCount:  1,
				secondBatchProcessedCount: 2,
				committedOffset:           2,
			},
		},
		{
			name:       "NoBackoff default marking with error",
			testConfig: tCfg{MessageMarking{}, configretry.BackOffConfig{Enabled: false}, true},
			want: assertions{
				firstBatchProcessedCount:  2,
				secondBatchProcessedCount: 4,
				committedOffset:           4,
			},
		},
		{
			name:       "BackOff after marking",
			testConfig: tCfg{MessageMarking{After: true}, configretry.NewDefaultBackOffConfig(), false},
			want: assertions{
				firstBatchProcessedCount:  2,
				secondBatchProcessedCount: 4,
				committedOffset:           4,
			},
		},
		{
			name:       "NoBackoff after marking",
			testConfig: tCfg{MessageMarking{After: true}, configretry.BackOffConfig{Enabled: false}, false},
			want: assertions{
				firstBatchProcessedCount:  2,
				secondBatchProcessedCount: 4,
				committedOffset:           4,
			},
		},
		// With error
		{
			name:       "BackOff after marking with error",
			testConfig: tCfg{MessageMarking{After: true}, configretry.NewDefaultBackOffConfig(), true},
			want: assertions{
				firstBatchProcessedCount:  1,
				secondBatchProcessedCount: 2,
				committedOffset:           0,
			},
		},
		{
			name:       "NoBackoff after marking with error",
			testConfig: tCfg{MessageMarking{After: true}, configretry.BackOffConfig{Enabled: false}, true},
			want: assertions{
				firstBatchProcessedCount:  1,
				secondBatchProcessedCount: 2,
				committedOffset:           0,
			},
		},
		// WithError OnError=true
		{
			name:       "BackOff after marking with error and OnError=true",
			testConfig: tCfg{MessageMarking{After: true, OnError: true}, configretry.NewDefaultBackOffConfig(), true},
			want: assertions{
				firstBatchProcessedCount:  2,
				secondBatchProcessedCount: 4,
				committedOffset:           4,
			},
		},
		{
			name:       "NoBackoff after marking with error and OnError=true",
			testConfig: tCfg{MessageMarking{After: true, OnError: true}, configretry.BackOffConfig{Enabled: false}, true},
			want: assertions{
				firstBatchProcessedCount:  2,
				secondBatchProcessedCount: 4,
				committedOffset:           4,
			},
		},
	}

	// Create some traces for sending to the otlp_spans topic.
	const topic = "otlp_spans"
	traces := testdata.GenerateTraces(5)
	data, err := (&ptrace.ProtoMarshaler{}).MarshalTraces(traces)
	require.NoError(t, err)
	rs := []*kgo.Record{
		{Topic: topic, Value: data},
		{Topic: topic, Value: data},
	}

	testShutdown := func(tb testing.TB, testConfig tCfg, want assertions) {
		// Test that the consumer shuts down while consuming a message and
		// commits the offset after it's left the group.

		kafkaClient, cfg := mustNewFakeCluster(tb, kfake.SeedTopics(1, topic))
		cfg.GroupID = tb.Name()
		cfg.AutoCommit = configkafka.AutoCommitConfig{Enable: true, Interval: 10 * time.Second}
		// Set MinFetchSize to ensure all records are fetched at once
		cfg.MinFetchSize = int32(len(data) * len(rs))
		// Use a very short MaxFetchWait to avoid delays when MinFetchSize cannot be met
		cfg.MaxFetchWait = 10 * time.Millisecond
		cfg.ErrorBackOff = testConfig.backOff
		cfg.MessageMarking = testConfig.mark

		var called atomic.Int64
		var wg sync.WaitGroup
		settings, _, _ := mustNewSettings(tb)
		newConsumeFunc := func() (newConsumeMessagesFunc, chan<- struct{}) {
			consuming := make(chan struct{})
			return func(component.Host, *receiverhelper.ObsReport, *metadata.TelemetryBuilder) (consumeMessagesFunc, error) {
				return func(ctx context.Context, _ iter.Seq2[kafkaMessage, attribute.Set]) error {
					wg.Add(1)
					defer wg.Done()

					<-consuming
					called.Add(1)
					// Wait for the consumer to shutdown.
					<-ctx.Done()
					if testConfig.returnError {
						return errors.New("error")
					}
					return nil
				}, nil
			}, consuming
		}

		test := func(tb testing.TB, expected int64) {
			ctx := t.Context()
			consumeFn, consuming := newConsumeFunc()
			consumer, e := newFranzKafkaConsumer(cfg, settings, []string{topic}, nil, consumeFn)
			require.NoError(tb, e)
			require.NoError(tb, consumer.Start(ctx, componenttest.NewNopHost()))
			require.NoError(tb, kafkaClient.ProduceSync(ctx, rs...).FirstErr())

			// Use longer timeout on Windows due to tick granularity and slower CI
			timeout := 2 * time.Second
			if runtime.GOOS == "windows" {
				timeout = 5 * time.Second
			}

			select {
			case consuming <- struct{}{}:
				close(consuming) // Close the channel so the rest exit.
			case <-time.After(timeout):
				tb.Fatal("expected to consume a message")
			}

			require.NoError(tb, consumer.Shutdown(ctx))
			wg.Wait() // Wait for the consume functions to exit.
			// Ensure that the consume function was called twice.
			assert.Equal(tb, expected, called.Load(), "consume function processed calls mismatch")
		}

		test(tb, want.firstBatchProcessedCount)
		test(tb, want.secondBatchProcessedCount)

		offsets, err := kadm.NewClient(kafkaClient).FetchOffsets(t.Context(), tb.Name())
		require.NoError(tb, err)
		// Lookup the last committed offset for partition 0
		offset, _ := offsets.Lookup(topic, 0)
		assert.Equal(tb, want.committedOffset, offset.At)
	}

	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			testShutdown(t, tc.testConfig, tc.want)
		})
	}
}

func TestConsumerShutdownNotStarted(t *testing.T) {
	_, cfg := mustNewFakeCluster(t, kfake.SeedTopics(1, "test"))
	settings, _, _ := mustNewSettings(t)
	consumeFn := func(component.Host, *receiverhelper.ObsReport, *metadata.TelemetryBuilder) (consumeMessagesFunc, error) {
		return func(_ context.Context, _ iter.Seq2[kafkaMessage, attribute.Set]) error {
			return nil
		}, nil
	}
	c, err := newFranzKafkaConsumer(cfg, settings, []string{"test"}, nil, consumeFn)
	require.NoError(t, err)

	for range 2 {
		require.NoError(t, c.Shutdown(t.Context()))
	}

	// Verify internal signal that there's nothing to shut down.
	// (Same package, so we can call the unexported helper.)
	require.False(t, c.triggerShutdown(), "triggerShutdown should indicate no-op when never started")
}

// TestRaceLostVsConsume verifies no data race occurs between concurrent
// message processing (which calls pc.add / pc.done) and partition revocation
// handling (lost() → pc.wait). It spins up a kfake cluster, floods them with
// records, and repeatedly invokes lost() while consumption is in-flight.
func TestRaceLostVsConsume(t *testing.T) {
	topic := "otlp_spans"
	kafkaClient, cfg := mustNewFakeCluster(t, kfake.SeedTopics(1, topic))
	cfg.GroupID = t.Name()
	cfg.MaxFetchSize = 1 // Force a lot of iterations of consume()
	cfg.AutoCommit = configkafka.AutoCommitConfig{
		Enable: true, Interval: 100 * time.Millisecond,
	}

	// Produce records.
	var rs []*kgo.Record
	for range 500 {
		traces := testdata.GenerateTraces(5)
		data, err := (&ptrace.ProtoMarshaler{}).MarshalTraces(traces)
		require.NoError(t, err)
		rs = append(rs, &kgo.Record{Topic: topic, Value: data})
	}
	require.NoError(t, kafkaClient.ProduceSync(t.Context(), rs...).FirstErr())
	settings, _, _ := mustNewSettings(t)

	// Noop consume function.
	consumeFn := func(component.Host, *receiverhelper.ObsReport, *metadata.TelemetryBuilder) (consumeMessagesFunc, error) {
		return func(context.Context, iter.Seq2[kafkaMessage, attribute.Set]) error {
			return nil
		}, nil
	}

	c, err := newFranzKafkaConsumer(cfg, settings, []string{topic}, nil, consumeFn)
	require.NoError(t, err)
	require.NoError(t, c.Start(t.Context(), componenttest.NewNopHost()))

	done := make(chan struct{})
	// Hammer lost/assigned and rebalance in a goroutine.
	go func() {
		defer close(done)
		topicMap := map[string][]int32{topic: {0}}
		for range 2000 {
			c.lost(t.Context(), nil, topicMap, false)
			c.assigned(t.Context(), kafkaClient, topicMap)
			c.client.ForceRebalance()
		}
	}()

	<-done
	require.NoError(t, c.Shutdown(t.Context()))
}

func TestLost(t *testing.T) {
	// It is possible that lost is called multiple times for the same partition
	// or called with a topic/partition that hasn't been assigned. This test
	// ensures that `lost` works without error in both cases.
	_, cfg := mustNewFakeCluster(t, kfake.SeedTopics(1, "test"))
	settings, _, _ := mustNewSettings(t)

	consumeFn := func(component.Host, *receiverhelper.ObsReport, *metadata.TelemetryBuilder) (consumeMessagesFunc, error) {
		return func(_ context.Context, _ iter.Seq2[kafkaMessage, attribute.Set]) error {
			return nil
		}, nil
	}
	c, err := newFranzKafkaConsumer(cfg, settings, []string{"test"}, nil, consumeFn)
	require.NoError(t, err)
	require.NoError(t, c.Start(t.Context(), componenttest.NewNopHost()))
	defer func() { require.NoError(t, c.Shutdown(t.Context())) }()

	// Call lost couple of times for same partition
	lostM := map[string][]int32{"test": {0}}
	c.lost(t.Context(), nil, lostM, false)
	c.lost(t.Context(), nil, lostM, false)

	// Call lost for a topic and partition that was not assigned
	c.lost(t.Context(), nil, map[string][]int32{"404": {0}}, true)
}

func TestFranzConsumer_UseLeaderEpoch_Smoke(t *testing.T) {
	topic := "otlp_spans"
	kafkaClient, cfg := mustNewFakeCluster(t, kfake.SeedTopics(1, topic))
	cfg.UseLeaderEpoch = false // <-- exercise the option
	cfg.GroupID = t.Name()
	cfg.AutoCommit = configkafka.AutoCommitConfig{Enable: true, Interval: 100 * time.Millisecond}

	var called atomic.Int64
	settings, _, _ := mustNewSettings(t)
	consumeFn := func(component.Host, *receiverhelper.ObsReport, *metadata.TelemetryBuilder) (consumeMessagesFunc, error) {
		return func(_ context.Context, _ iter.Seq2[kafkaMessage, attribute.Set]) error {
			called.Add(1)
			return nil
		}, nil
	}

	// produce a couple of records
	traces := testdata.GenerateTraces(5)
	data, err := (&ptrace.ProtoMarshaler{}).MarshalTraces(traces)
	require.NoError(t, err)
	rs := []*kgo.Record{
		{Topic: topic, Value: data},
		{Topic: topic, Value: data},
	}

	c, err := newFranzKafkaConsumer(cfg, settings, []string{topic}, nil, consumeFn)
	require.NoError(t, err)
	require.NoError(t, c.Start(t.Context(), componenttest.NewNopHost()))
	require.NoError(t, kafkaClient.ProduceSync(t.Context(), rs...).FirstErr())

	// wait briefly for consumption
	deadline := time.After(2 * time.Second)
	for called.Load() < 2 {
		select {
		case <-deadline:
			t.Fatalf("expected to consume 2 records, got %d", called.Load())
		case <-time.After(25 * time.Millisecond):
		}
	}

	require.NoError(t, c.Shutdown(t.Context()))
}

func TestMakeUseLeaderEpochAdjuster_ClearsEpoch(t *testing.T) {
	adj := makeClearLeaderEpochAdjuster()

	input := map[string]map[int32]kgo.Offset{
		"t": {
			0: kgo.NewOffset().At(42).WithEpoch(7),
			1: kgo.NewOffset().At(100), // no epoch set
		},
	}
	out, err := adj(t.Context(), input)
	require.NoError(t, err)

	require.Equal(t, kgo.NewOffset().At(42).WithEpoch(-1), out["t"][0])
	require.Equal(t, kgo.NewOffset().At(100).WithEpoch(-1), out["t"][1])
}

// TestExcludeTopicWithRegex tests that exclude_topic works correctly with regex topic patterns.
// It creates three topics (logs-a, logs-b, logs-c) matching the pattern ^logs-.*
// and excludes logs-a and logs-b using ^logs-(a|b)$, expecting only logs-c to be consumed.
func TestExcludeTopicWithRegex(t *testing.T) {
	// Create three topics: logs-a, logs-b, logs-c
	kafkaClient, cfg := mustNewFakeCluster(t,
		kfake.SeedTopics(1, "logs-a"),
		kfake.SeedTopics(1, "logs-b"),
		kfake.SeedTopics(1, "logs-c"),
	)
	cfg.GroupID = t.Name()
	cfg.AutoCommit = configkafka.AutoCommitConfig{Enable: true, Interval: 100 * time.Millisecond}

	// Prepare test data
	traces := testdata.GenerateTraces(5)
	data, err := (&ptrace.ProtoMarshaler{}).MarshalTraces(traces)
	require.NoError(t, err)

	// Produce records to all three topics
	rs := []*kgo.Record{
		{Topic: "logs-a", Value: data},
		{Topic: "logs-b", Value: data},
		{Topic: "logs-c", Value: data},
	}
	require.NoError(t, kafkaClient.ProduceSync(t.Context(), rs...).FirstErr())

	// Track which topics were consumed
	consumedTopics := make(map[string]int)
	var mu sync.Mutex
	var called atomic.Int64

	settings, _, _ := mustNewSettings(t)
	consumeFn := func(component.Host, *receiverhelper.ObsReport, *metadata.TelemetryBuilder) (consumeMessagesFunc, error) {
		return func(_ context.Context, msgs iter.Seq2[kafkaMessage, attribute.Set]) error {
			for msg, _ := range msgs {
				mu.Lock()
				consumedTopics[msg.topic()]++
				mu.Unlock()
				called.Add(1)
			}
			return nil
		}, nil
	}

	// Create consumer with regex topic pattern and exclude pattern
	c, err := newFranzKafkaConsumer(
		cfg,
		settings,
		[]string{"^logs-.*"},     // Match all logs-* topics
		[]string{"^logs-(a|b)$"}, // Exclude logs-a and logs-b
		consumeFn,
	)
	require.NoError(t, err)
	require.NoError(t, c.Start(t.Context(), componenttest.NewNopHost()))
	defer func() { require.NoError(t, c.Shutdown(t.Context())) }()

	// Wait for consumption (should only consume 1 record from logs-c)
	deadline := time.After(5 * time.Second)
	for called.Load() < 1 {
		select {
		case <-deadline:
			t.Fatalf("expected to consume 1 record, got %d", called.Load())
		case <-time.After(50 * time.Millisecond):
		}
	}

	// Give it a bit more time to ensure no other messages are consumed
	time.Sleep(500 * time.Millisecond)

	// Verify results
	mu.Lock()
	defer mu.Unlock()

	require.Equal(t, int64(1), called.Load(), "should consume exactly 1 record")
	require.Equal(t, 0, consumedTopics["logs-a"], "logs-a should be excluded")
	require.Equal(t, 0, consumedTopics["logs-b"], "logs-b should be excluded")
	require.Equal(t, 1, consumedTopics["logs-c"], "logs-c should be consumed")
}

func TestBatchModeProcessing(t *testing.T) {
	topic := t.Name()
	kafkaClient, cfg := mustNewFakeCluster(t, kfake.SeedTopics(1, topic))
	settings, _, _ := mustNewSettings(t)

	// Enable per_poll batch mode
	cfg.Batch.Mode = BatchModePerPoll

	// Create test records
	traces := testdata.GenerateTraces(1)
	data, err := (&ptrace.ProtoMarshaler{}).MarshalTraces(traces)
	require.NoError(t, err)

	// Produce multiple records
	numRecords := 5
	rs := make([]*kgo.Record, numRecords)
	for i := range numRecords {
		rs[i] = &kgo.Record{Topic: topic, Value: data}
	}

	var batchCalls atomic.Int64
	var totalMsgsInBatches atomic.Int64

	// Create consume function that tracks batch calls
	consumeFn := func(component.Host, *receiverhelper.ObsReport, *metadata.TelemetryBuilder) (consumeMessagesFunc, error) {
		return func(_ context.Context, msgs iter.Seq2[kafkaMessage, attribute.Set]) error {
			batchCalls.Add(1)
			var count int64
			for range msgs {
				count++
			}
			totalMsgsInBatches.Add(count)
			return nil
		}, nil
	}

	ctx := t.Context()
	consumer, err := newFranzKafkaConsumer(cfg, settings, []string{topic}, nil, consumeFn)
	require.NoError(t, err)
	require.NoError(t, consumer.Start(ctx, componenttest.NewNopHost()))

	// Produce records
	require.NoError(t, kafkaClient.ProduceSync(ctx, rs...).FirstErr())

	// Wait for batch processing
	deadline := time.After(5 * time.Second)
	for totalMsgsInBatches.Load() < int64(numRecords) {
		select {
		case <-deadline:
			t.Fatalf("expected to process %d messages in batches, got %d", numRecords, totalMsgsInBatches.Load())
		case <-time.After(50 * time.Millisecond):
		}
	}

	require.NoError(t, consumer.Shutdown(ctx))

	// Verify batch processing - messages should be processed in batches, not one by one
	assert.GreaterOrEqual(t, batchCalls.Load(), int64(1), "should have at least one batch call")
	assert.Equal(t, int64(numRecords), totalMsgsInBatches.Load(), "all messages should be processed")
}

func TestBatchModeWithErrors(t *testing.T) {
	topic := t.Name()
	kafkaClient, cfg := mustNewFakeCluster(t, kfake.SeedTopics(1, topic))
	settings, _, _ := mustNewSettings(t)

	// Enable per_poll batch mode with backoff
	cfg.Batch.Mode = BatchModePerPoll
	cfg.ErrorBackOff = configretry.BackOffConfig{
		Enabled:         true,
		InitialInterval: 10 * time.Millisecond,
		MaxInterval:     50 * time.Millisecond,
		MaxElapsedTime:  200 * time.Millisecond,
	}
	cfg.MessageMarking.OnError = true // Mark even on error

	// Create test records
	traces := testdata.GenerateTraces(1)
	data, err := (&ptrace.ProtoMarshaler{}).MarshalTraces(traces)
	require.NoError(t, err)

	rs := []*kgo.Record{
		{Topic: topic, Value: data},
		{Topic: topic, Value: data},
	}

	var batchCalls atomic.Int64

	// Create consume function that fails on first attempt
	consumeFn := func(component.Host, *receiverhelper.ObsReport, *metadata.TelemetryBuilder) (consumeMessagesFunc, error) {
		return func(_ context.Context, _ iter.Seq2[kafkaMessage, attribute.Set]) error {
			calls := batchCalls.Add(1)
			if calls == 1 {
				return errors.New("transient error")
			}
			return nil
		}, nil
	}

	ctx := t.Context()
	consumer, err := newFranzKafkaConsumer(cfg, settings, []string{topic}, nil, consumeFn)
	require.NoError(t, err)
	require.NoError(t, consumer.Start(ctx, componenttest.NewNopHost()))

	// Produce records
	require.NoError(t, kafkaClient.ProduceSync(ctx, rs...).FirstErr())

	// Wait for batch processing with retry
	deadline := time.After(5 * time.Second)
	for batchCalls.Load() < 2 {
		select {
		case <-deadline:
			t.Fatalf("expected batch to be retried, got %d calls", batchCalls.Load())
		case <-time.After(50 * time.Millisecond):
		}
	}

	require.NoError(t, consumer.Shutdown(ctx))

	// Verify that batch was retried
	assert.GreaterOrEqual(t, batchCalls.Load(), int64(2), "batch should be retried at least once")
}

func TestPerPartitionBatchMode(t *testing.T) {
	topic := t.Name()
	kafkaClient, cfg := mustNewFakeCluster(t, kfake.SeedTopics(1, topic))
	settings, _, _ := mustNewSettings(t)

	// Enable per_partition batch mode
	cfg.Batch.Mode = BatchModePerPartition

	// Create test records
	traces := testdata.GenerateTraces(1)
	data, err := (&ptrace.ProtoMarshaler{}).MarshalTraces(traces)
	require.NoError(t, err)

	// Produce multiple records to single partition
	numRecords := 5
	rs := make([]*kgo.Record, numRecords)
	for i := range numRecords {
		rs[i] = &kgo.Record{Topic: topic, Value: data}
	}

	var batchCalls atomic.Int64
	var totalMsgsInBatches atomic.Int64

	// Create consume function that tracks batch calls
	consumeFn := func(component.Host, *receiverhelper.ObsReport, *metadata.TelemetryBuilder) (consumeMessagesFunc, error) {
		return func(_ context.Context, msgs iter.Seq2[kafkaMessage, attribute.Set]) error {
			batchCalls.Add(1)
			var count int64
			for range msgs {
				count++
			}
			totalMsgsInBatches.Add(count)
			return nil
		}, nil
	}

	ctx := t.Context()
	consumer, err := newFranzKafkaConsumer(cfg, settings, []string{topic}, nil, consumeFn)
	require.NoError(t, err)
	require.NoError(t, consumer.Start(ctx, componenttest.NewNopHost()))

	// Produce records
	require.NoError(t, kafkaClient.ProduceSync(ctx, rs...).FirstErr())

	// Wait for processing
	deadline := time.After(5 * time.Second)
	for totalMsgsInBatches.Load() < int64(numRecords) {
		select {
		case <-deadline:
			t.Fatalf("expected to process %d messages, got %d", numRecords, totalMsgsInBatches.Load())
		case <-time.After(50 * time.Millisecond):
		}
	}

	require.NoError(t, consumer.Shutdown(ctx))

	// Verify per-partition batching:
	// - Messages should be processed in batches (not one-by-one like non-batch mode)
	// - All messages should be processed
	assert.GreaterOrEqual(t, batchCalls.Load(), int64(1), "should have at least one batch call")
	assert.Equal(t, int64(numRecords), totalMsgsInBatches.Load(), "all messages should be processed")

	// Key difference from non-batch: fewer calls than messages (batching occurred)
	// In non-batch mode, we'd have numRecords calls. In batch mode, we have fewer.
	assert.Less(t, batchCalls.Load(), int64(numRecords), "should batch messages (fewer calls than messages)")
}

func TestPerPartitionBatchModeWithError(t *testing.T) {
	topic := t.Name()
	kafkaClient, cfg := mustNewFakeCluster(t, kfake.SeedTopics(1, topic))
	settings, _, _ := mustNewSettings(t)

	// Enable per_partition batch mode with backoff
	cfg.Batch.Mode = BatchModePerPartition
	cfg.ErrorBackOff = configretry.BackOffConfig{
		Enabled:         true,
		InitialInterval: 10 * time.Millisecond,
		MaxInterval:     50 * time.Millisecond,
		MaxElapsedTime:  200 * time.Millisecond,
	}
	cfg.MessageMarking.OnError = true // Mark even on error

	// Create test records
	traces := testdata.GenerateTraces(1)
	data, err := (&ptrace.ProtoMarshaler{}).MarshalTraces(traces)
	require.NoError(t, err)

	rs := []*kgo.Record{
		{Topic: topic, Value: data},
		{Topic: topic, Value: data},
	}

	var batchCalls atomic.Int64

	// Create consume function that fails on first attempt
	consumeFn := func(component.Host, *receiverhelper.ObsReport, *metadata.TelemetryBuilder) (consumeMessagesFunc, error) {
		return func(_ context.Context, _ iter.Seq2[kafkaMessage, attribute.Set]) error {
			calls := batchCalls.Add(1)
			if calls == 1 {
				return errors.New("transient error")
			}
			return nil
		}, nil
	}

	ctx := t.Context()
	consumer, err := newFranzKafkaConsumer(cfg, settings, []string{topic}, nil, consumeFn)
	require.NoError(t, err)
	require.NoError(t, consumer.Start(ctx, componenttest.NewNopHost()))

	// Produce records
	require.NoError(t, kafkaClient.ProduceSync(ctx, rs...).FirstErr())

	// Wait for batch processing with retry
	deadline := time.After(5 * time.Second)
	for batchCalls.Load() < 2 {
		select {
		case <-deadline:
			t.Fatalf("expected batch to be retried, got %d calls", batchCalls.Load())
		case <-time.After(50 * time.Millisecond):
		}
	}

	require.NoError(t, consumer.Shutdown(ctx))

	// Verify that batch was retried
	assert.GreaterOrEqual(t, batchCalls.Load(), int64(2), "batch should be retried at least once")
}

func TestBatchModeErrorSkipping(t *testing.T) {
	// Test that batch mode with mark_before (After=false) skips errors and continues processing.
	// This tests the fix for batchHandler.close error handling.
	topic := t.Name()
	kafkaClient, cfg := mustNewFakeCluster(t, kfake.SeedTopics(1, topic))
	settings, _, observedLogs := mustNewSettings(t)

	// Enable per_poll batch mode with default marking (After=false = mark_before)
	cfg.Batch.Mode = BatchModePerPoll
	// Default MessageMarking: After=false, OnError=false, OnPermanentError=false

	// Create test records
	traces := testdata.GenerateTraces(1)
	data, err := (&ptrace.ProtoMarshaler{}).MarshalTraces(traces)
	require.NoError(t, err)

	rs := []*kgo.Record{
		{Topic: topic, Value: data},
		{Topic: topic, Value: data},
	}

	var batchCalls atomic.Int64

	// Create consume function that returns a permanent error on first call
	consumeFn := func(component.Host, *receiverhelper.ObsReport, *metadata.TelemetryBuilder) (consumeMessagesFunc, error) {
		return func(_ context.Context, _ iter.Seq2[kafkaMessage, attribute.Set]) error {
			calls := batchCalls.Add(1)
			if calls == 1 {
				// Return a permanent error - should be skipped in mark_before mode
				return consumererror.NewPermanent(errors.New("permanent error"))
			}
			return nil
		}, nil
	}

	ctx := t.Context()
	consumer, err := newFranzKafkaConsumer(cfg, settings, []string{topic}, nil, consumeFn)
	require.NoError(t, err)
	require.NoError(t, consumer.Start(ctx, componenttest.NewNopHost()))

	// Produce first batch of records
	require.NoError(t, kafkaClient.ProduceSync(ctx, rs...).FirstErr())

	// Wait for first batch to be processed (with error)
	deadline := time.After(5 * time.Second)
	for batchCalls.Load() < 1 {
		select {
		case <-deadline:
			t.Fatalf("expected batch to be processed, got %d calls", batchCalls.Load())
		case <-time.After(50 * time.Millisecond):
		}
	}

	// Produce second batch of records
	require.NoError(t, kafkaClient.ProduceSync(ctx, rs...).FirstErr())

	// Wait for second batch to be processed (should succeed)
	deadline = time.After(5 * time.Second)
	for batchCalls.Load() < 2 {
		select {
		case <-deadline:
			t.Fatalf("expected second batch to be processed, got %d calls", batchCalls.Load())
		case <-time.After(50 * time.Millisecond):
		}
	}

	require.NoError(t, consumer.Shutdown(ctx))

	// Verify that both batches were processed (error was skipped, not fatal)
	assert.GreaterOrEqual(t, batchCalls.Load(), int64(2), "both batches should be processed")

	// Verify error logs - should have "batch processing failed" and "failed to consume batch, skipping..."
	errorLogs := observedLogs.FilterLevelExact(zapcore.ErrorLevel).All()
	var foundBatchFailed, foundSkipping bool
	for _, log := range errorLogs {
		if log.Message == "batch processing failed" {
			foundBatchFailed = true
		}
		if log.Message == "failed to consume batch, skipping due to message_marking config" {
			foundSkipping = true
		}
	}
	assert.True(t, foundBatchFailed, "should log 'batch processing failed'")
	assert.True(t, foundSkipping, "should log 'failed to consume batch, skipping due to message_marking config'")
}

func TestBatchModeFatalError(t *testing.T) {
	// Test that batch mode with mark_after (After=true) and fatal error stops processing.
	// This tests the fatal error path in batchHandler.close.
	topic := t.Name()
	kafkaClient, cfg := mustNewFakeCluster(t, kfake.SeedTopics(1, topic))
	settings, _, observedLogs := mustNewSettings(t)

	// Enable per_poll batch mode with mark_after (After=true)
	cfg.Batch.Mode = BatchModePerPoll
	cfg.MessageMarking.After = true
	// OnError=false, OnPermanentError=false (default) means permanent errors are fatal

	// Create test records
	traces := testdata.GenerateTraces(1)
	data, err := (&ptrace.ProtoMarshaler{}).MarshalTraces(traces)
	require.NoError(t, err)

	rs := []*kgo.Record{
		{Topic: topic, Value: data},
		{Topic: topic, Value: data},
	}

	var batchCalls atomic.Int64

	// Create consume function that always returns a permanent error
	consumeFn := func(component.Host, *receiverhelper.ObsReport, *metadata.TelemetryBuilder) (consumeMessagesFunc, error) {
		return func(_ context.Context, _ iter.Seq2[kafkaMessage, attribute.Set]) error {
			batchCalls.Add(1)
			// Return a permanent error - should be fatal in mark_after mode with default config
			return consumererror.NewPermanent(errors.New("permanent error"))
		}, nil
	}

	ctx := t.Context()
	consumer, err := newFranzKafkaConsumer(cfg, settings, []string{topic}, nil, consumeFn)
	require.NoError(t, err)
	require.NoError(t, consumer.Start(ctx, componenttest.NewNopHost()))

	// Produce records
	require.NoError(t, kafkaClient.ProduceSync(ctx, rs...).FirstErr())

	// Wait for batch to be processed
	deadline := time.After(5 * time.Second)
	for batchCalls.Load() < 1 {
		select {
		case <-deadline:
			t.Fatalf("expected batch to be processed, got %d calls", batchCalls.Load())
		case <-time.After(50 * time.Millisecond):
		}
	}

	// Give some time to ensure no retry happens (error is fatal, not retried)
	time.Sleep(200 * time.Millisecond)

	require.NoError(t, consumer.Shutdown(ctx))

	// Verify that only one batch call was made (error was fatal, not retried)
	assert.Equal(t, int64(1), batchCalls.Load(), "should only process once (fatal error)")

	// Verify error logs - should have "batch processing failed" and "not marking offsets..."
	errorLogs := observedLogs.FilterLevelExact(zapcore.ErrorLevel).All()
	var foundBatchFailed, foundNotMarking bool
	for _, log := range errorLogs {
		if log.Message == "batch processing failed" {
			foundBatchFailed = true
		}
		if log.Message == "not marking offsets due to message_marking configuration, pausing affected partitions" {
			foundNotMarking = true
		}
	}
	assert.True(t, foundBatchFailed, "should log 'batch processing failed'")
	assert.True(t, foundNotMarking, "should log 'not marking offsets due to message_marking configuration, pausing affected partitions'")
}

func TestBatchModeMarkAfterCommitsOffsets(t *testing.T) {
	// Test that batch mode with mark_after (After=true) correctly marks and commits offsets
	// via markBatchRecords after successful processing.
	topic := t.Name()
	kafkaClient, cfg := mustNewFakeCluster(t, kfake.SeedTopics(1, topic))
	settings, _, _ := mustNewSettings(t)

	// Enable per_poll batch mode with mark_after (After=true)
	cfg.Batch.Mode = BatchModePerPoll
	cfg.MessageMarking.After = true
	// Disable auto-commit to verify manual commits via markBatchRecords
	cfg.AutoCommit.Enable = false

	// Create test records
	traces := testdata.GenerateTraces(1)
	data, err := (&ptrace.ProtoMarshaler{}).MarshalTraces(traces)
	require.NoError(t, err)

	numRecords := 5
	rs := make([]*kgo.Record, numRecords)
	for i := range numRecords {
		rs[i] = &kgo.Record{Topic: topic, Value: data}
	}

	var totalMsgsProcessed atomic.Int64

	// Create consume function that succeeds
	consumeFn := func(component.Host, *receiverhelper.ObsReport, *metadata.TelemetryBuilder) (consumeMessagesFunc, error) {
		return func(_ context.Context, msgs iter.Seq2[kafkaMessage, attribute.Set]) error {
			var count int64
			for range msgs {
				count++
			}
			totalMsgsProcessed.Add(count)
			return nil
		}, nil
	}

	ctx := t.Context()
	consumer, err := newFranzKafkaConsumer(cfg, settings, []string{topic}, nil, consumeFn)
	require.NoError(t, err)
	require.NoError(t, consumer.Start(ctx, componenttest.NewNopHost()))

	// Produce records
	require.NoError(t, kafkaClient.ProduceSync(ctx, rs...).FirstErr())

	// Wait for all messages to be processed
	deadline := time.After(5 * time.Second)
	for totalMsgsProcessed.Load() < int64(numRecords) {
		select {
		case <-deadline:
			t.Fatalf("expected to process %d messages, got %d", numRecords, totalMsgsProcessed.Load())
		case <-time.After(50 * time.Millisecond):
		}
	}

	require.NoError(t, consumer.Shutdown(ctx))

	// Verify committed offset - should be numRecords (offset 5 for 5 messages starting at 0)
	offsets, err := kadm.NewClient(kafkaClient).FetchOffsets(ctx, cfg.ConsumerConfig.GroupID)
	require.NoError(t, err)
	offset, _ := offsets.Lookup(topic, 0)
	assert.Equal(t, int64(numRecords), offset.At, "committed offset should match number of records processed via markBatchRecords")
}

func TestPerPartitionBatchModeErrorSkipping(t *testing.T) {
	// Test that per-partition batch mode with mark_before (After=false) skips errors and continues.
	// This tests the error skipping path in perPartitionBatchHandler.handleMessages.
	topic := t.Name()
	kafkaClient, cfg := mustNewFakeCluster(t, kfake.SeedTopics(1, topic))
	settings, _, observedLogs := mustNewSettings(t)

	// Enable per_partition batch mode with default marking (After=false = mark_before)
	cfg.Batch.Mode = BatchModePerPartition
	// Default MessageMarking: After=false, OnError=false, OnPermanentError=false

	// Create test records
	traces := testdata.GenerateTraces(1)
	data, err := (&ptrace.ProtoMarshaler{}).MarshalTraces(traces)
	require.NoError(t, err)

	rs := []*kgo.Record{
		{Topic: topic, Value: data},
		{Topic: topic, Value: data},
	}

	var batchCalls atomic.Int64

	// Create consume function that returns a permanent error on first call
	consumeFn := func(component.Host, *receiverhelper.ObsReport, *metadata.TelemetryBuilder) (consumeMessagesFunc, error) {
		return func(_ context.Context, _ iter.Seq2[kafkaMessage, attribute.Set]) error {
			calls := batchCalls.Add(1)
			if calls == 1 {
				// Return a permanent error - should be skipped in mark_before mode
				return consumererror.NewPermanent(errors.New("permanent error"))
			}
			return nil
		}, nil
	}

	ctx := t.Context()
	consumer, err := newFranzKafkaConsumer(cfg, settings, []string{topic}, nil, consumeFn)
	require.NoError(t, err)
	require.NoError(t, consumer.Start(ctx, componenttest.NewNopHost()))

	// Produce first batch of records
	require.NoError(t, kafkaClient.ProduceSync(ctx, rs...).FirstErr())

	// Wait for first batch to be processed (with error)
	deadline := time.After(5 * time.Second)
	for batchCalls.Load() < 1 {
		select {
		case <-deadline:
			t.Fatalf("expected batch to be processed, got %d calls", batchCalls.Load())
		case <-time.After(50 * time.Millisecond):
		}
	}

	// Produce second batch of records
	require.NoError(t, kafkaClient.ProduceSync(ctx, rs...).FirstErr())

	// Wait for second batch to be processed (should succeed)
	deadline = time.After(5 * time.Second)
	for batchCalls.Load() < 2 {
		select {
		case <-deadline:
			t.Fatalf("expected second batch to be processed, got %d calls", batchCalls.Load())
		case <-time.After(50 * time.Millisecond):
		}
	}

	require.NoError(t, consumer.Shutdown(ctx))

	// Verify that both batches were processed (error was skipped, not fatal)
	assert.GreaterOrEqual(t, batchCalls.Load(), int64(2), "both batches should be processed")

	// Verify error logs - should have "failed to consume partition batch, skipping..."
	errorLogs := observedLogs.FilterLevelExact(zapcore.ErrorLevel).All()
	var foundSkipping bool
	for _, log := range errorLogs {
		if log.Message == "failed to consume partition batch, skipping due to message_marking config" {
			foundSkipping = true
		}
	}
	assert.True(t, foundSkipping, "should log 'failed to consume partition batch, skipping due to message_marking config'")
}

func TestPerPartitionBatchModeFatalError(t *testing.T) {
	// Test that per-partition batch mode with mark_after (After=true) and fatal error stops processing.
	// This tests the isFatal path in perPartitionBatchHandler.handleMessages (line 296).
	topic := t.Name()
	kafkaClient, cfg := mustNewFakeCluster(t, kfake.SeedTopics(1, topic))
	settings, _, observedLogs := mustNewSettings(t)

	// Enable per_partition batch mode with mark_after (After=true)
	cfg.Batch.Mode = BatchModePerPartition
	cfg.MessageMarking.After = true
	// OnError=false, OnPermanentError=false (default) means permanent errors are fatal

	// Create test records
	traces := testdata.GenerateTraces(1)
	data, err := (&ptrace.ProtoMarshaler{}).MarshalTraces(traces)
	require.NoError(t, err)

	rs := []*kgo.Record{
		{Topic: topic, Value: data},
		{Topic: topic, Value: data},
	}

	var batchCalls atomic.Int64

	// Create consume function that always returns a permanent error
	consumeFn := func(component.Host, *receiverhelper.ObsReport, *metadata.TelemetryBuilder) (consumeMessagesFunc, error) {
		return func(_ context.Context, _ iter.Seq2[kafkaMessage, attribute.Set]) error {
			batchCalls.Add(1)
			// Return a permanent error - should be fatal in mark_after mode with default config
			return consumererror.NewPermanent(errors.New("permanent error"))
		}, nil
	}

	ctx := t.Context()
	consumer, err := newFranzKafkaConsumer(cfg, settings, []string{topic}, nil, consumeFn)
	require.NoError(t, err)
	require.NoError(t, consumer.Start(ctx, componenttest.NewNopHost()))

	// Produce records
	require.NoError(t, kafkaClient.ProduceSync(ctx, rs...).FirstErr())

	// Wait for batch to be processed
	deadline := time.After(5 * time.Second)
	for batchCalls.Load() < 1 {
		select {
		case <-deadline:
			t.Fatalf("expected batch to be processed, got %d calls", batchCalls.Load())
		case <-time.After(50 * time.Millisecond):
		}
	}

	// Give some time to ensure no retry happens (error is fatal, not retried)
	time.Sleep(200 * time.Millisecond)

	require.NoError(t, consumer.Shutdown(ctx))

	// Verify that only one batch call was made (error was fatal, not retried)
	assert.Equal(t, int64(1), batchCalls.Load(), "should only process once (fatal error)")

	// Verify error logs - should have "unable to process partition batch"
	errorLogs := observedLogs.FilterLevelExact(zapcore.ErrorLevel).All()
	var foundUnableToProcess bool
	for _, log := range errorLogs {
		if log.Message == "unable to process partition batch" {
			foundUnableToProcess = true
		}
	}
	assert.True(t, foundUnableToProcess, "should log 'unable to process partition batch'")
}

func TestPerPollBatchModeMultiPartition(t *testing.T) {
	// Test that per_poll mode correctly batches messages across multiple partitions.
	topic := t.Name()
	numPartitions := 3
	cluster, clientConfig := kafkatest.NewCluster(t, kfake.SeedTopics(int32(numPartitions), topic))

	// Create a producer client with manual partitioning so we control which partition each record lands on
	producerClient, err := kgo.NewClient(
		kgo.SeedBrokers(cluster.ListenAddrs()...),
		kgo.RecordPartitioner(kgo.ManualPartitioner()),
		kgo.ProducerBatchCompression(kgo.NoCompression()),
	)
	require.NoError(t, err)
	t.Cleanup(producerClient.Close)
	t.Cleanup(func() { deleteConsumerGroups(t, producerClient) })

	cfg := createDefaultConfig().(*Config)
	cfg.ClientConfig = clientConfig
	cfg.InitialOffset = "earliest"
	cfg.MaxFetchWait = 10 * time.Millisecond
	cfg.Telemetry.Metrics.KafkaReceiverRecordsDelay.Enabled = true
	settings, _, _ := mustNewSettings(t)

	// Enable per_poll batch mode
	cfg.Batch.Mode = BatchModePerPoll

	// Create test records
	traces := testdata.GenerateTraces(1)
	data, err := (&ptrace.ProtoMarshaler{}).MarshalTraces(traces)
	require.NoError(t, err)

	// Produce records to specific partitions using manual partitioner
	numRecordsPerPartition := 3
	numRecords := numPartitions * numRecordsPerPartition
	rs := make([]*kgo.Record, numRecords)
	for i := range numRecords {
		rs[i] = &kgo.Record{
			Topic:     topic,
			Value:     data,
			Partition: int32(i % numPartitions),
		}
	}

	var batchCalls atomic.Int64
	var totalMsgsInBatches atomic.Int64
	var partitionsSeen sync.Map

	// Create consume function that tracks batch calls and partitions
	consumeFn := func(component.Host, *receiverhelper.ObsReport, *metadata.TelemetryBuilder) (consumeMessagesFunc, error) {
		return func(_ context.Context, msgs iter.Seq2[kafkaMessage, attribute.Set]) error {
			batchCalls.Add(1)
			var count int64
			for msg, _ := range msgs {
				count++
				partitionsSeen.Store(msg.partition(), true)
			}
			totalMsgsInBatches.Add(count)
			return nil
		}, nil
	}

	ctx := t.Context()
	consumer, err := newFranzKafkaConsumer(cfg, settings, []string{topic}, nil, consumeFn)
	require.NoError(t, err)
	require.NoError(t, consumer.Start(ctx, componenttest.NewNopHost()))

	// Produce records to specific partitions
	require.NoError(t, producerClient.ProduceSync(ctx, rs...).FirstErr())

	// Wait for all messages to be processed
	deadline := time.After(5 * time.Second)
	for totalMsgsInBatches.Load() < int64(numRecords) {
		select {
		case <-deadline:
			t.Fatalf("expected to process %d messages, got %d", numRecords, totalMsgsInBatches.Load())
		case <-time.After(50 * time.Millisecond):
		}
	}

	require.NoError(t, consumer.Shutdown(ctx))

	// Verify all messages were processed
	assert.Equal(t, int64(numRecords), totalMsgsInBatches.Load(), "all messages should be processed")

	// Verify messages from multiple partitions were seen
	var partitionCount int
	partitionsSeen.Range(func(_, _ any) bool {
		partitionCount++
		return true
	})
	assert.Equal(t, numPartitions, partitionCount, "should see messages from all partitions")

	// In per_poll mode, messages from multiple partitions should be batched together,
	// resulting in fewer batch calls than the total number of records.
	assert.Less(t, batchCalls.Load(), int64(numRecords), "should batch messages across partitions")
}

func TestPerPartitionBatchModeMetricAssertion(t *testing.T) {
	// Test that KafkaReceiverBatchSize metric is recorded with correct values.
	topic := t.Name()
	kafkaClient, cfg := mustNewFakeCluster(t, kfake.SeedTopics(1, topic))
	settings, tel, _ := mustNewSettings(t)

	// Enable per_partition batch mode
	cfg.Batch.Mode = BatchModePerPartition

	// Create test records
	traces := testdata.GenerateTraces(1)
	data, err := (&ptrace.ProtoMarshaler{}).MarshalTraces(traces)
	require.NoError(t, err)

	numRecords := 5
	rs := make([]*kgo.Record, numRecords)
	for i := range numRecords {
		rs[i] = &kgo.Record{Topic: topic, Value: data}
	}

	var totalMsgsInBatches atomic.Int64

	// Create consume function
	consumeFn := func(component.Host, *receiverhelper.ObsReport, *metadata.TelemetryBuilder) (consumeMessagesFunc, error) {
		return func(_ context.Context, msgs iter.Seq2[kafkaMessage, attribute.Set]) error {
			var count int64
			for range msgs {
				count++
			}
			totalMsgsInBatches.Add(count)
			return nil
		}, nil
	}

	ctx := t.Context()
	consumer, err := newFranzKafkaConsumer(cfg, settings, []string{topic}, nil, consumeFn)
	require.NoError(t, err)
	require.NoError(t, consumer.Start(ctx, componenttest.NewNopHost()))

	// Produce records
	require.NoError(t, kafkaClient.ProduceSync(ctx, rs...).FirstErr())

	// Wait for processing
	deadline := time.After(5 * time.Second)
	for totalMsgsInBatches.Load() < int64(numRecords) {
		select {
		case <-deadline:
			t.Fatalf("expected to process %d messages, got %d", numRecords, totalMsgsInBatches.Load())
		case <-time.After(50 * time.Millisecond):
		}
	}

	require.NoError(t, consumer.Shutdown(ctx))

	// Verify that the batch_size metric was recorded
	got, err := tel.GetMetric("otelcol_kafka_receiver_batch_size")
	require.NoError(t, err)
	assert.Equal(t, "otelcol_kafka_receiver_batch_size", got.Name)
	assert.NotEmpty(t, got.Data, "batch_size metric should have data")
}
