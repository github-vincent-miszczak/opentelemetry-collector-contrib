// Copyright The OpenTelemetry Authors
// SPDX-License-Identifier: Apache-2.0

package kafkareceiver // import "github.com/open-telemetry/opentelemetry-collector-contrib/receiver/kafkareceiver"

import (
	"context"
	"errors"
	"maps"
	"net"
	"sync"
	"sync/atomic"
	"time"

	"github.com/cenkalti/backoff/v4"
	"github.com/twmb/franz-go/pkg/kgo"
	"go.opentelemetry.io/collector/component"
	"go.opentelemetry.io/collector/component/componentstatus"
	"go.opentelemetry.io/collector/consumer/consumererror"
	"go.opentelemetry.io/collector/receiver"
	"go.opentelemetry.io/collector/receiver/receiverhelper"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/metric"
	"go.uber.org/zap"

	"github.com/open-telemetry/opentelemetry-collector-contrib/internal/kafka"
	"github.com/open-telemetry/opentelemetry-collector-contrib/receiver/kafkareceiver/internal/metadata"
)

type topicPartition struct {
	topic     string
	partition int32
}

// franzConsumer implements a Kafka consumer using the franz-go client library.
type franzConsumer struct {
	config           *Config
	topics           []string
	excludeTopics    []string
	settings         receiver.Settings
	telemetryBuilder *metadata.TelemetryBuilder

	// Message processing (works for both batch and non-batch via slice)
	newConsumeFn    newConsumeMessagesFunc
	consumeMessages consumeMessagesFunc
	batch           *batchAccumulator // Only used in batch mode

	mu             sync.RWMutex
	started        chan struct{}
	consumerClosed chan struct{}
	closing        chan struct{}

	client      *kgo.Client
	obsrecv     *receiverhelper.ObsReport
	assignments map[topicPartition]*pc

	// ---- status reporting ----
	host         component.Host
	stoppingOnce sync.Once
	stoppedOnce  sync.Once
}

// pc represents the partition consumer shared information.
type pc struct {
	logger *zap.Logger
	attrs  attribute.Set

	ctx    context.Context
	cancel context.CancelCauseFunc
	// Not safe for concurrent use, this field is never accessed concurrently.
	backOff *backoff.ExponentialBackOff

	mu sync.RWMutex // protects the fields below
	// wg tracks the number of in-flight message processing goroutines for this
	// partition. The wg must not be used directly; instead, the helper methods
	// add() and done() should be called to safely mutate it. These methods ensure
	// that no new goroutines are added once the partition consumer is stopping
	// (i.e. after the partition is lost / revoked).
	wg sync.WaitGroup
}

type partitionResult struct {
	index int

	records             []*kgo.Record
	pc                  *pc
	topicPartition      *topicPartition
	fetchTopicPartition *kgo.FetchTopicPartition
}

// batchAccumulator accumulates results from multiple partitions for batch processing.
//
// Concurrency model: reset() is called before partition goroutines are spawned,
// append() is called concurrently from partition goroutines (each writing to a
// unique index), and iterResults/getSize are called after wg.Wait(). The
// wg.Wait() provides the happens-before guarantee between writes and reads,
// so no additional synchronization is needed beyond the atomic on size
// (which is read during accumulation to track progress).
type batchAccumulator struct {
	results []*partitionResult
	size    atomic.Int64
}

func newBatchAccumulator() *batchAccumulator {
	return &batchAccumulator{
		results: make([]*partitionResult, 0),
	}
}

func (b *batchAccumulator) iterResults(yield func(*partitionResult) bool) {
	for _, pr := range b.results {
		if pr == nil {
			continue
		}
		if len(pr.records) == 0 {
			continue
		}
		if !yield(pr) {
			return
		}
	}
}

// reset initializes the batch accumulator for a new batch, resizing the results slice if needed and clearing previous results
// size is the number of partitions in the current assignment
func (b *batchAccumulator) reset(size int) {
	if size != len(b.results) {
		b.results = make([]*partitionResult, size)
	} else {
		for i := range b.results {
			b.results[i] = nil // clear previous results in case a partition is no longer assigned
		}
	}
	b.size.Store(0)
}

// append stores a partition result at its pre-assigned index.
// Thread-safety: each goroutine writes to a unique index (guaranteed by
// fetchTopicPartitionIndex), so concurrent calls do not race on the slice.
// close() is called after wg.Wait(), providing a happens-before guarantee.
func (b *batchAccumulator) append(pr *partitionResult) {
	b.results[pr.index] = pr
	b.size.Add(int64(len(pr.records)))
}

// batchHandler handles message processing for a partition's records.
type batchHandler interface {
	// processPartitionRecords processes the records from a partition.
	// Returns any fatal offset.
	processPartitionRecords(ctx context.Context, partitionResult *partitionResult) (fatalOffset int64)

	// close finalizes processing after all partitions have been handled.
	// In per_poll mode, this is where the accumulated batch is processed.
	// In per_record and per_partition modes, this is a no-op.
	close(ctx context.Context)
}

// perRecordHandler processes messages one by one.
type perRecordHandler struct {
	consumer *franzConsumer
}

func (h *perRecordHandler) processPartitionRecords(ctx context.Context, pr *partitionResult) int64 {
	fatalOffset := int64(-1)
	var lastProcessed *kgo.Record

	for _, msg := range pr.records {
		// Pre-mark if configured
		if !h.consumer.config.MessageMarking.After {
			h.consumer.client.MarkCommitRecords(msg)
		}

		// Record telemetry
		h.consumer.telemetryBuilder.KafkaReceiverCurrentOffset.Record(ctx, msg.Offset,
			metric.WithAttributeSet(pr.pc.attrs))

		// Process message with retry (single message via iterator)
		if err := h.consumer.processWithRetry(pr.pc.ctx, pr.pc.backOff, pr.pc.logger, func() error {
			return h.consumer.consumeMessages(pr.pc.ctx, singleMessageIter(wrapFranzMsg(msg), pr.pc.attrs))
		}); err != nil {
			if !h.consumer.skippable(err) {
				// Can't mark → stop
				pr.pc.logger.Error("unable to process message",
					zap.Error(err),
					zap.Int64("offset", msg.Offset),
				)
				fatalOffset = msg.Offset
				return fatalOffset
			}

			// Skip message (pre-marking: already marked; post-marking: postHandle will mark lastProcessed)
			pr.pc.logger.Error("failed to consume message, skipping due to message_marking config",
				zap.Error(err),
				zap.Int64("offset", msg.Offset),
			)
		}
		lastProcessed = msg
	}

	if lastProcessed == nil {
		return -1
	}
	h.consumer.recordOffsetLag(ctx, lastProcessed.Offset, pr.fetchTopicPartition.HighWatermark, pr.pc.attrs)
	if h.consumer.config.MessageMarking.After {
		h.consumer.client.MarkCommitRecords(lastProcessed)
	}

	return fatalOffset
}

func (h *perRecordHandler) close(_ context.Context) {}

// perPollHandler accumulates records and processes them as a batch in close().
// we use this over using Fetches.RecordIter() to keep the same per-partition processing logic regardless of batch mode, including per-partition telemetry recording.
type perPollHandler struct {
	consumer *franzConsumer
	acc      *batchAccumulator
}

func (h *perPollHandler) processPartitionRecords(ctx context.Context, pr *partitionResult) int64 {
	for _, msg := range pr.records {
		// Pre-mark if configured
		if !h.consumer.config.MessageMarking.After {
			h.consumer.client.MarkCommitRecords(msg)
		}

		// Record telemetry
		h.consumer.telemetryBuilder.KafkaReceiverCurrentOffset.Record(ctx, msg.Offset,
			metric.WithAttributeSet(pr.pc.attrs))
	}
	h.acc.append(pr)

	return -1
}

// close processes the accumulated batch after all partition goroutines have finished.
// Unlike processPartitionRecords (which returns a fatalOffset for the caller to pause),
// close() handles partition pausing directly because the batch spans multiple partitions
// and errors must be applied to all of them at once.
func (h *perPollHandler) close(ctx context.Context) {
	if h.acc.size.Load() == 0 {
		return
	}

	// Record batch size metric per partition
	for pr := range h.acc.iterResults {
		h.consumer.telemetryBuilder.KafkaReceiverBatchSize.Record(ctx, int64(len(pr.records)),
			metric.WithAttributeSet(pr.pc.attrs))
	}

	// Create batch-level backoff
	var batchBackOff *backoff.ExponentialBackOff
	if h.consumer.config.ErrorBackOff.Enabled {
		batchBackOff = newExponentialBackOff(h.consumer.config.ErrorBackOff)
	}

	// Create streaming iterator directly from accumulated results.
	// Note: on retry, the entire batch is re-iterated and re-unmarshalled.
	// This is a deliberate trade-off: avoiding cached state keeps memory usage
	// bounded and simplifies the retry path at the cost of redundant work.
	messagesIter := func(yield func(kafkaMessage, attribute.Set) bool) {
		for pr := range h.acc.iterResults {
			for _, rec := range pr.records {
				if !yield(wrapFranzMsg(rec), pr.pc.attrs) {
					return
				}
			}
		}
	}

	// Process batch with retry
	err := h.consumer.processWithRetry(ctx, batchBackOff, h.consumer.settings.Logger, func() error {
		return h.consumer.consumeMessages(ctx, messagesIter)
	})
	// Handle offset marking based on error and config
	if err != nil {
		h.consumer.settings.Logger.Error("batch processing failed", zap.Error(err))
		if !h.consumer.skippable(err) {
			h.consumer.settings.Logger.Error("not marking offsets due to message_marking configuration, pausing affected partitions")
			// Pause all affected partitions (similar to non-batch mode)
			for pr := range h.acc.iterResults {
				h.consumer.pausePartition(pr.topicPartition.topic, pr.topicPartition.partition, pr.records[0].Offset, h.consumer.settings.Logger)
			}
			return
		}
		// Error is skipped (mark_before: already marked, mark_after: will mark below)
		h.consumer.settings.Logger.Error("failed to consume batch, skipping due to message_marking config",
			zap.Int64("batch_size", h.acc.size.Load()),
		)
	}

	for pr := range h.acc.iterResults {
		last := pr.records[len(pr.records)-1]
		h.consumer.recordOffsetLag(ctx, last.Offset, pr.fetchTopicPartition.HighWatermark, pr.pc.attrs)
	}
	// Mark offsets if After mode (success or error was skipped)
	if h.consumer.config.MessageMarking.After {
		for pr := range h.acc.iterResults {
			last := pr.records[len(pr.records)-1]
			h.consumer.client.MarkCommitRecords(last)
		}
	}
}

// perPartitionBatchHandler processes all partition records as a single batch.
// Unlike batchHandler which accumulates across all partitions, this processes
// each partition's batch independently in the partition goroutine.
type perPartitionBatchHandler struct {
	consumer *franzConsumer
}

func (h *perPartitionBatchHandler) processPartitionRecords(ctx context.Context, pr *partitionResult) int64 {
	if len(pr.records) == 0 {
		return -1
	}

	// Record batch size metric
	h.consumer.telemetryBuilder.KafkaReceiverBatchSize.Record(ctx, int64(len(pr.records)),
		metric.WithAttributeSet(pr.pc.attrs))

	// Pre-mark and record telemetry before creating the iterator,
	// so these side effects are not re-executed on retry.
	for _, msg := range pr.records {
		if !h.consumer.config.MessageMarking.After {
			h.consumer.client.MarkCommitRecords(msg)
		}
		h.consumer.telemetryBuilder.KafkaReceiverCurrentOffset.Record(ctx, msg.Offset,
			metric.WithAttributeSet(pr.pc.attrs))
	}

	messagesIter := func(yield func(kafkaMessage, attribute.Set) bool) {
		for _, msg := range pr.records {
			if !yield(wrapFranzMsg(msg), pr.pc.attrs) {
				return
			}
		}
	}

	// Process entire partition batch with retry
	if err := h.consumer.processWithRetry(pr.pc.ctx, pr.pc.backOff, pr.pc.logger, func() error {
		return h.consumer.consumeMessages(pr.pc.ctx, messagesIter)
	}); err != nil {
		if !h.consumer.skippable(err) {
			// Can't mark → stop
			pr.pc.logger.Error("unable to process partition batch",
				zap.Error(err),
				zap.Int("batch_size", len(pr.records)),
				zap.Int64("first_offset", pr.records[0].Offset),
				zap.Int64("last_offset", pr.records[len(pr.records)-1].Offset),
			)
			return pr.records[0].Offset // Fatal at first message of batch
		}

		// Skip batch (pre-marking: already marked; post-marking: postHandle will mark lastProcessed)
		pr.pc.logger.Error("failed to consume partition batch, skipping due to message_marking config",
			zap.Error(err),
			zap.Int("batch_size", len(pr.records)),
		)
	}
	lastProcessed := pr.records[len(pr.records)-1]
	h.consumer.recordOffsetLag(ctx, lastProcessed.Offset, pr.fetchTopicPartition.HighWatermark, pr.pc.attrs)
	if h.consumer.config.MessageMarking.After {
		h.consumer.client.MarkCommitRecords(lastProcessed)
	}

	return -1
}

func (h *perPartitionBatchHandler) close(_ context.Context) {}

// add increments the wait group counter if the partition consumer is not
// stopping. It returns true if the counter was incremented, false otherwise.
func (p *pc) add(delta int) bool {
	p.mu.RLock()
	defer p.mu.RUnlock()
	select {
	case <-p.ctx.Done():
		return false
	default:
	}
	p.wg.Add(delta)
	return true
}

// cancelContext cancels the partition consumer context while holding the write
// lock.
func (p *pc) cancelContext(err error) {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.cancel(err)
}

// done decrements the wait group counter.
func (p *pc) done() { p.wg.Done() }

// wait waits for all in-flight goroutines to finish.
func (p *pc) wait() { p.wg.Wait() }

// newFranzKafkaConsumer creates a new franz-go based Kafka consumer
func newFranzKafkaConsumer(
	config *Config,
	set receiver.Settings,
	topics []string,
	excludeTopics []string,
	newConsumeFn newConsumeMessagesFunc,
) (*franzConsumer, error) {
	telemetryBuilder, err := metadata.NewTelemetryBuilder(set.TelemetrySettings)
	if err != nil {
		return nil, err
	}

	var batch *batchAccumulator
	if config.Batch.Mode == BatchModePerPoll {
		batch = newBatchAccumulator()
	}

	return &franzConsumer{
		config:           config,
		topics:           topics,
		excludeTopics:    excludeTopics,
		newConsumeFn:     newConsumeFn,
		batch:            batch,
		settings:         set,
		telemetryBuilder: telemetryBuilder,
		started:          make(chan struct{}),
		consumerClosed:   make(chan struct{}),
		closing:          make(chan struct{}),
		assignments:      make(map[topicPartition]*pc),
	}, nil
}

// reportStatus emits a component status event if we have a host.
func (c *franzConsumer) reportStatus(s componentstatus.Status) {
	if c.host == nil {
		return
	}
	componentstatus.ReportStatus(c.host, componentstatus.NewEvent(s))
}

// reportRecoverable reports a recoverable error status event.
func (c *franzConsumer) reportRecoverable(err error) {
	if c.host == nil || err == nil {
		return
	}
	componentstatus.ReportStatus(c.host, componentstatus.NewRecoverableErrorEvent(err))
}

// skippable determines if an error can be skipped based on its type (permanent vs transient) and the message marking configuration. If the error is a backoffDoneError, it is only skippable if the message marking config allows skipping (since context cancellation during backoff is considered fatal if we can't skip).
func (c *franzConsumer) skippable(err error) bool {
	isPermanent := consumererror.IsPermanent(err)
	isBackoffDone := errors.As(err, &backoffDoneError{})
	canSkip := (isPermanent && c.config.MessageMarking.OnPermanentError) || (!isPermanent && c.config.MessageMarking.OnError)

	// Context cancellation during backoff fatal if can't skip
	if isBackoffDone {
		return canSkip
	}

	return !c.config.MessageMarking.After || canSkip
}

type backoffDoneError struct {
	error
}

// processWithRetry executes fn with exponential backoff retry for transient errors.
func (c *franzConsumer) processWithRetry(ctx context.Context, backOff *backoff.ExponentialBackOff, logger *zap.Logger, fn func() error) error {
	if backOff != nil {
		defer backOff.Reset()
	}

	for {
		err := fn()
		if err == nil {
			return nil
		}

		// No retry for permanent errors
		if consumererror.IsPermanent(err) {
			return err
		}

		// Apply backoff for transient errors
		if backOff != nil {
			delay := backOff.NextBackOff()
			if delay != backoff.Stop {
				logger.Info("Backing off due to error",
					zap.Error(err),
					zap.Duration("delay", delay),
				)
				select {
				case <-ctx.Done():
					return backoffDoneError{context.Cause(ctx)}
				case <-time.After(delay):
					continue
				}
			}
			logger.Warn("Max backoff elapsed",
				zap.Duration("max_elapsed_time", backOff.MaxElapsedTime),
			)
		}

		return err
	}
}

// newMessagesHandler creates the appropriate handler based on batch config.
func (c *franzConsumer) newMessagesHandler(assignmentsLen int) batchHandler {
	switch c.config.Batch.Mode {
	case BatchModePerPoll:
		c.batch.reset(assignmentsLen) // Reset accumulator for each consume cycle
		return &perPollHandler{
			consumer: c,
			acc:      c.batch,
		}
	case BatchModePerPartition:
		return &perPartitionBatchHandler{consumer: c}
	default: // per_record or empty (default)
		return &perRecordHandler{consumer: c}
	}
}

// pausePartition pauses fetching from a partition due to a fatal error.
func (c *franzConsumer) pausePartition(topic string, partition int32, offset int64, logger *zap.Logger) {
	c.client.PauseFetchPartitions(map[string][]int32{topic: {partition}})
	logger.Error("pausing consumption of this topic/partition due to message_marking configuration",
		zap.String("topic", topic),
		zap.Int32("partition", partition),
		zap.Int64("offset", offset),
	)
}

// recordOffsetLag records the offset lag metric.
func (c *franzConsumer) recordOffsetLag(ctx context.Context, currentOffset, highWatermark int64, attrs attribute.Set) {
	c.telemetryBuilder.KafkaReceiverOffsetLag.Record(ctx,
		(highWatermark-1)-currentOffset,
		metric.WithAttributeSet(attrs),
	)
}

func (c *franzConsumer) Start(ctx context.Context, host component.Host) error {
	c.mu.Lock()
	defer c.mu.Unlock()
	select {
	case <-c.closing:
		return errors.New("franz kafka consumer already shut down")
	case <-c.started:
		return errors.New("franz kafka consumer already started")
	default:
		close(c.started)
	}

	// Report "Starting" as soon as Start() is called.
	c.host = host
	c.reportStatus(componentstatus.StatusStarting)

	obsrecv, err := receiverhelper.NewObsReport(receiverhelper.ObsReportSettings{
		ReceiverID:             c.settings.ID,
		Transport:              transport,
		ReceiverCreateSettings: c.settings,
	})
	if err != nil {
		return err
	}
	c.obsrecv = obsrecv

	var hooks kgo.Hook = c
	if c.config.Telemetry.Metrics.KafkaReceiverRecordsDelay.Enabled {
		hooks = franzConsumerWithOptionalHooks{c}
	}

	// Create franz-go consumer client
	opts := []kgo.Opt{
		kgo.OnPartitionsAssigned(c.assigned),
		kgo.OnPartitionsRevoked(func(ctx context.Context, _ *kgo.Client, m map[string][]int32) {
			c.lost(ctx, c.client, m, false)
		}),
		kgo.OnPartitionsLost(func(ctx context.Context, _ *kgo.Client, m map[string][]int32) {
			c.lost(ctx, c.client, m, true)
		}),
		kgo.WithHooks(hooks),
	}

	if !c.config.UseLeaderEpoch {
		opts = append(opts, kgo.AdjustFetchOffsetsFn(makeClearLeaderEpochAdjuster()))
	}

	// Create franz-go consumer client
	client, err := kafka.NewFranzConsumerGroup(
		ctx,
		host,
		c.config.ClientConfig,
		c.config.ConsumerConfig,
		c.topics,
		c.excludeTopics,
		c.settings.Logger,
		opts...,
	)
	if err != nil {
		return err
	}
	c.client = client

	cm, err := c.newConsumeFn(host, c.obsrecv, c.telemetryBuilder)
	if err != nil {
		return err
	}
	c.consumeMessages = cm

	go c.consumeLoop(context.Background())
	return nil
}

func (c *franzConsumer) consumeLoop(ctx context.Context) {
	// When the loop exits, report Stopped.
	defer func() {
		c.stoppedOnce.Do(func() { c.reportStatus(componentstatus.StatusStopped) })
		close(c.consumerClosed)
	}()

	for {
		// MaxPollRecords controls how many records are returned per poll.
		// When 0, returns all internally buffered records (unlimited).
		// Negative values are rejected by config validation.
		maxRecords := c.config.ConsumerConfig.MaxPollRecords
		if maxRecords <= 0 {
			maxRecords = -1 // franz-go convention for unlimited
		}
		if !c.consume(ctx, maxRecords) {
			return
		}
	}
}

// consume consumes a batch of messages from the Kafka topic. This is meant to
// be called in a loop until consume returns false.
func (c *franzConsumer) consume(ctx context.Context, size int) bool {
	fetch := c.client.PollRecords(ctx, size)

	if err := fetch.Err0(); fetch.IsClientClosed() {
		c.settings.Logger.Info("consumer stopped", zap.Error(err))
		return false // Shut down the consumer loop.
	}
	// There's a variety of errors that are returned by fetch.Errors(). We
	// handle the errors that require a client restart above. The rest can
	// simply be logged and keep fetching.
	var hasError bool

	fetch.EachError(func(topic string, partition int32, err error) {
		c.settings.Logger.Error("consumer fetch error", zap.Error(err),
			zap.String("topic", topic),
			zap.Int64("partition", int64(partition)),
		)
		// Report recoverable error while consuming.
		c.reportRecoverable(err)
		if !hasError {
			hasError = true
		}
	})
	if hasError || fetch.Empty() {
		return true // Return right away after errors or empty fetch.
	}

	// Acquire the read lock on each consume to ensure the client is not closed
	// and the assignments map is not modified while consuming. Copy the map
	// to avoid locking for the duration of the consume loop.
	c.mu.RLock()
	assignments := make(map[topicPartition]*pc, len(c.assignments))
	maps.Copy(assignments, c.assignments)
	c.mu.RUnlock()

	// Create batch for this consume cycle (resets batch accumulator if needed)
	batch := c.newMessagesHandler(len(assignments))

	var wg sync.WaitGroup

	// assign an index to each topic partition in the fetch to correlate with batch accumulator results (if batch enabled)
	var fetchTopicPartitionIndex int

	// Process messages on a per partition basis, wait for them to finish and
	// commit the processed records (if autocommit is disabled)
	fetch.EachPartition(func(p kgo.FetchTopicPartition) {
		count := len(p.Records)
		if count == 0 {
			return // Skip partitions without any records.
		}
		tp := topicPartition{topic: p.Topic, partition: p.Partition}
		assign, ok := assignments[tp]
		// NOTE(marclop): This could happen if the partition is lost between
		// the time the assignments map is copied and the partition is accessed.
		if !ok {
			c.settings.Logger.Warn(
				"attempted to process records for a partition not assigned to this consumer",
				zap.String("topic", tp.topic),
				zap.Int64("partition", int64(tp.partition)),
			)
			return
		}
		// Try to add a new in-flight message processing goroutine to the
		// partition consumer. Return immediately if the partition has been
		// lost or reassigned.
		if !assign.add(1) {
			return
		}
		wg.Add(1)
		assign.logger.Debug("processing fetched records",
			zap.Int("count", count),
			zap.Int64("start_offset", p.Records[0].Offset),
			zap.Int64("end_offset", p.Records[count-1].Offset),
		)
		go func(pr *partitionResult) {
			defer wg.Done()
			defer pr.pc.done()

			fatalOffset := batch.processPartitionRecords(ctx, pr)
			if fatalOffset > -1 {
				c.pausePartition(pr.topicPartition.topic, pr.topicPartition.partition, fatalOffset, pr.pc.logger)
			}
		}(&partitionResult{
			records:             p.Records,
			pc:                  assign,
			topicPartition:      &tp,
			fetchTopicPartition: &p,
			index:               fetchTopicPartitionIndex,
		})

		fetchTopicPartitionIndex++
	})
	// Wait for all records to be processed and commit if autocommit=false.
	wg.Wait()

	// Finalize processing (per_poll: processes accumulated messages and marks offsets; per_record/per_partition: no-op)
	batch.close(ctx)

	if !c.config.AutoCommit.Enable {
		if err := c.client.CommitMarkedOffsets(ctx); err != nil {
			c.settings.Logger.Error("failed to commit offsets", zap.Error(err))
			// Surface as recoverable error.
			c.reportRecoverable(err)
		}
	}
	return true
}

func (c *franzConsumer) Shutdown(ctx context.Context) error {
	// Report Stopping at shutdown start.
	c.stoppingOnce.Do(func() { c.reportStatus(componentstatus.StatusStopping) })

	if !c.triggerShutdown() {
		// Idempotent: never fail if not started.
		// We still want to ensure Stopped is eventually emitted (consumeLoop defer handles it).
		// However, if the loop was never started, emit Stopped here too.
		c.stoppedOnce.Do(func() { c.reportStatus(componentstatus.StatusStopped) })
		return nil
	}

	select {
	case <-ctx.Done():
		return context.Cause(ctx)
	case <-c.consumerClosed:
	}

	return nil
}

// If it returns false, the caller should return immediately.
func (c *franzConsumer) triggerShutdown() bool {
	c.mu.Lock()
	select {
	case <-c.started:
	default: // Return immediately if the receiver hasn't started.
		c.mu.Unlock()
		return false
	}
	select {
	case <-c.closing:
		c.mu.Unlock()
		return true
	default:
		close(c.closing)
		client := c.client
		c.mu.Unlock()
		// Close the client without holding the write mutex, otherwise, the
		// Shutdown will deadlock when `franzConsumer` inevitably calls the
		// lost/assigned callback.
		if client != nil {
			client.Close()
		}
	}
	return true
}

// assigned must be set as kgo.OnPartitionsAssigned callback. Ensuring all
// assigned partitions to this consumer process received records.
func (c *franzConsumer) assigned(ctx context.Context, _ *kgo.Client, assigned map[string][]int32) {
	// Report OK on each successful assignment so we can recover status after transient errors.
	c.reportStatus(componentstatus.StatusOK)

	c.mu.Lock()
	defer c.mu.Unlock()
	for topic, partitions := range assigned {
		for _, partition := range partitions {
			c.telemetryBuilder.KafkaReceiverPartitionStart.Add(context.Background(), 1)
			partitionConsumer := pc{
				backOff: newExponentialBackOff(c.config.ErrorBackOff),
				logger: c.settings.Logger.With(
					zap.String("topic", topic),
					zap.Int64("partition", int64(partition)),
				),
				attrs: attribute.NewSet(
					attribute.String("topic", topic),
					attribute.Int64("partition", int64(partition)),
				),
			}
			partitionConsumer.ctx, partitionConsumer.cancel = context.WithCancelCause(ctx)
			c.assignments[topicPartition{topic: topic, partition: partition}] = &partitionConsumer
		}
	}
}

// lost must be set both on kgo.OnPartitionsLost and kgo.OnPartitionsReassigned
// callbacks. Ensures that partitions that are lost (see kgo.OnPartitionsLost
// for more details) or reassigned (see kgo.OnPartitionsReassigned for more
// details) have their partition consumer stopped.
// This callback must finish within the re-balance timeout.
func (c *franzConsumer) lost(ctx context.Context, _ *kgo.Client,
	lost map[string][]int32, fatal bool,
) {
	c.mu.Lock()
	defer c.mu.Unlock()
	var wg sync.WaitGroup
	for topic, partitions := range lost {
		for _, partition := range partitions {
			tp := topicPartition{topic: topic, partition: partition}
			// In some cases, it is possible for the `lost` to be called with
			// no assignments. So, check if assignments exists first.
			//
			// - OnPartitionLost can be called without the group ever joining
			// and getting assigned.
			// - OnPartitionRevoked can be called multiple times for cooperative
			// balancer on topic lost/deleted.
			if pc, ok := c.assignments[tp]; ok {
				delete(c.assignments, tp)
				// Cancel also locks the partition consumer. This ensures that
				// the partition consumer stops processing messages when the
				// partition is lost or reassigned.
				pc.cancelContext(errors.New(
					"stopping processing: partition reassigned or lost",
				))
				wg.Add(1)
				go func() {
					defer wg.Done()
					pc.wait()
				}()
				c.telemetryBuilder.KafkaReceiverPartitionClose.Add(context.Background(), 1)
			}
		}
	}
	if fatal {
		return
	}
	// Wait for all partition consumers to exit before committing marked offsets.
	wg.Wait()
	// NOTE(marclop) commit the marked offsets when the partition is rebalanced
	// away from this consumer.
	if err := c.client.CommitMarkedOffsets(ctx); err != nil {
		c.settings.Logger.Error("failed to commit marked offsets", zap.Error(err))
		// Report recoverable error on commit errors.
		c.reportRecoverable(err)
	}
}

// The methods below implement the relevant franz-go hook interfaces
// record the metrics defined in the metadata telemetry.

func (c *franzConsumer) OnBrokerConnect(meta kgo.BrokerMetadata, _ time.Duration, _ net.Conn, err error) {
	outcome := "success"
	if err != nil {
		outcome = "failure"
	}
	c.telemetryBuilder.KafkaBrokerConnects.Add(
		context.Background(),
		1,
		metric.WithAttributes(
			attribute.String("node_id", kgo.NodeName(meta.NodeID)),
			attribute.String("outcome", outcome),
		),
	)
}

func (c *franzConsumer) OnBrokerDisconnect(meta kgo.BrokerMetadata, _ net.Conn) {
	c.telemetryBuilder.KafkaBrokerClosed.Add(
		context.Background(),
		1,
		metric.WithAttributes(attribute.String("node_id", kgo.NodeName(meta.NodeID))),
	)
}

func (c *franzConsumer) OnBrokerThrottle(meta kgo.BrokerMetadata, throttleInterval time.Duration, _ bool) {
	// KafkaBrokerThrottlingDuration is deprecated in favor of KafkaBrokerThrottlingLatency.
	c.telemetryBuilder.KafkaBrokerThrottlingDuration.Record(
		context.Background(),
		throttleInterval.Milliseconds(),
		metric.WithAttributes(attribute.String("node_id", kgo.NodeName(meta.NodeID))),
	)
	c.telemetryBuilder.KafkaBrokerThrottlingLatency.Record(
		context.Background(),
		throttleInterval.Seconds(),
		metric.WithAttributes(attribute.String("node_id", kgo.NodeName(meta.NodeID))),
	)
}

func (c *franzConsumer) OnBrokerRead(meta kgo.BrokerMetadata, _ int16, _ int, readWait, timeToRead time.Duration, err error) {
	outcome := "success"
	if err != nil {
		outcome = "failure"
	}
	// KafkaReceiverLatency is deprecated in favor of KafkaReceiverReadLatency.
	c.telemetryBuilder.KafkaReceiverLatency.Record(
		context.Background(),
		readWait.Milliseconds()+timeToRead.Milliseconds(),
		metric.WithAttributes(
			attribute.String("node_id", kgo.NodeName(meta.NodeID)),
			attribute.String("outcome", outcome),
		),
	)
	c.telemetryBuilder.KafkaReceiverReadLatency.Record(
		context.Background(),
		readWait.Seconds()+timeToRead.Seconds(),
		metric.WithAttributes(
			attribute.String("node_id", kgo.NodeName(meta.NodeID)),
			attribute.String("outcome", outcome),
		),
	)
}

// OnFetchBatchRead is called once per batch read from Kafka.
// https://pkg.go.dev/github.com/twmb/franz-go/pkg/kgo#HookFetchBatchRead
func (c *franzConsumer) OnFetchBatchRead(meta kgo.BrokerMetadata, topic string, partition int32, m kgo.FetchBatchMetrics) {
	attrs := []attribute.KeyValue{
		attribute.String("node_id", kgo.NodeName(meta.NodeID)),
		attribute.String("topic", topic),
		attribute.Int64("partition", int64(partition)),
		attribute.String("compression_codec", compressionFromCodec(m.CompressionType)),
		attribute.String("outcome", "success"),
	}
	// KafkaReceiverMessages is deprecated in favor of KafkaReceiverRecords.
	c.telemetryBuilder.KafkaReceiverMessages.Add(
		context.Background(),
		int64(m.NumRecords),
		metric.WithAttributes(attrs...),
	)
	c.telemetryBuilder.KafkaReceiverRecords.Add(
		context.Background(),
		int64(m.NumRecords),
		metric.WithAttributes(attrs...),
	)
	c.telemetryBuilder.KafkaReceiverBytes.Add(
		context.Background(),
		int64(m.CompressedBytes),
		metric.WithAttributes(attrs...),
	)
	c.telemetryBuilder.KafkaReceiverBytesUncompressed.Add(
		context.Background(),
		int64(m.UncompressedBytes),
		metric.WithAttributes(attrs...),
	)
}

// franzConsumerWithOptionalHooks wraps franzConsumer
// so the optional OnFetchRecordUnbuffered can be enabled.
type franzConsumerWithOptionalHooks struct {
	*franzConsumer
}

// OnFetchRecordUnbuffered is called when a fetched record is unbuffered and ready to be processed.
// Note that this hook may slow down high-volume consuming a bit.
// https://pkg.go.dev/github.com/twmb/franz-go/pkg/kgo#HookFetchRecordUnbuffered
func (c franzConsumerWithOptionalHooks) OnFetchRecordUnbuffered(r *kgo.Record, polled bool) {
	if !polled {
		return // Record metrics when polled by `client.PollRecords()`.
	}
	c.telemetryBuilder.KafkaReceiverRecordsDelay.Record(
		context.Background(),
		time.Since(r.Timestamp).Seconds(),
		metric.WithAttributes(
			attribute.String("topic", r.Topic),
			attribute.Int64("partition", int64(r.Partition)),
		),
	)
}

func compressionFromCodec(c uint8) string {
	// CompressionType signifies which algorithm the batch was compressed
	// with.
	//
	// 0 is no compression, 1 is gzip, 2 is snappy, 3 is lz4, and 4 is
	// zstd.
	switch c {
	case 0:
		return "none"
	case 1:
		return "gzip"
	case 2:
		return "snappy"
	case 3:
		return "lz4"
	case 4:
		return "zstd"
	default:
		return "unknown"
	}
}

func makeClearLeaderEpochAdjuster() func(context.Context, map[string]map[int32]kgo.Offset) (map[string]map[int32]kgo.Offset, error) {
	return func(_ context.Context, topics map[string]map[int32]kgo.Offset) (map[string]map[int32]kgo.Offset, error) {
		for _, parts := range topics {
			for p, off := range parts {
				parts[p] = off.WithEpoch(-1)
			}
		}
		return topics, nil
	}
}
