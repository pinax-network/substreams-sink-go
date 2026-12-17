package sink

import (
	"context"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"log"
	"strings"
	"sync/atomic"
	"time"

	"github.com/cenkalti/backoff/v4"
	"github.com/streamingfast/bstream"
	"github.com/streamingfast/derr"
	"github.com/streamingfast/dgrpc"
	"github.com/streamingfast/logging"
	"github.com/streamingfast/shutter"
	"github.com/streamingfast/substreams/client"
	"github.com/streamingfast/substreams/manifest"
	pbsubstreamsrpc "github.com/streamingfast/substreams/pb/sf/substreams/rpc/v2"
	pbsubstreams "github.com/streamingfast/substreams/pb/sf/substreams/v1"
	"go.uber.org/zap"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/metadata"
	"google.golang.org/protobuf/proto"
)

const defaultAgent = "substreams-sink/go-generic"

// undoBufferDrainTimeout bounds the handling of the blocks drained from the undo buffer on stop,
// see [WithDrainUndoBufferOnStop].
const undoBufferDrainTimeout = 10 * time.Second

// IgnoreOutputModuleType can be used instead of the expected output module type
// when you want to validate this yourself, for example if you accept multiple
// output type(s).
const IgnoreOutputModuleType string = "@!##_IgnoreOutputModuleType_##!@"

// InferOutputModuleFromPackage can be used instead of the actual module's output name
// and has the effect that output module is extracted directly from the [pbsubstreams.Package]
// via the `SinkModule` field.
const InferOutputModuleFromPackage string = "@!##_InferOutputModuleFromSpkg_##!@"

type Sinker struct {
	*shutter.Shutter

	// Constructor (ordered)
	mode             SubstreamsMode
	NoopMode         bool
	pkg              *pbsubstreams.Package
	outputModule     *pbsubstreams.Module
	outputModuleHash string
	clientConfig     *client.SubstreamsClientConfig
	logger           *zap.Logger
	tracer           logging.Tracer

	// Options
	backOff           backoff.BackOff
	buffer            *blockDataBuffer
	drainBufferOnStop bool
	blockRange        *bstream.Range
	infiniteRetry     bool
	finalBlocksOnly   bool
	livenessChecker   LivenessChecker
	extraHeaders      []string
	agent             string
	idleTimeout       time.Duration

	// State
	stats                   *Stats
	requestActiveStartBlock uint64
	linearHandoffBlock      uint64

	// lastHandledCursor is the cursor of the last block or undo signal the handler accepted. With an
	// undo buffer, the cursor of the stream (the last block received) is ahead of it.
	lastHandledCursor *Cursor
	// unhandledMessage is true while a received message is being handled, and stays true if that failed.
	unhandledMessage bool
	drainTimeout     time.Duration

	// runDone is closed when Run returns, runErr must only be read after that
	runStarted atomic.Bool
	runDone    chan struct{}
	runErr     error
}

func New(
	mode SubstreamsMode,
	NoopMode bool,
	pkg *pbsubstreams.Package,
	outputModule *pbsubstreams.Module,
	hash manifest.ModuleHash,
	clientConfig *client.SubstreamsClientConfig,
	logger *zap.Logger,
	tracer logging.Tracer,
	opts ...Option,
) (*Sinker, error) {

	bo := backoff.NewExponentialBackOff()
	bo.MaxElapsedTime = 0

	s := &Sinker{
		Shutter:          shutter.New(),
		clientConfig:     clientConfig,
		pkg:              pkg,
		outputModule:     outputModule,
		outputModuleHash: hex.EncodeToString(hash),
		mode:             mode,
		NoopMode:         NoopMode,
		agent:            defaultAgent,
		backOff:          bo,
		stats:            newStats(logger),
		drainTimeout:     undoBufferDrainTimeout,
		runDone:          make(chan struct{}),
		logger:           logger,
		tracer:           tracer,
	}

	for _, opt := range opts {
		opt(s)
	}

	if s.finalBlocksOnly && s.buffer != nil {
		s.logger.Debug("discarding undo buffer since final blocks only requested")
		s.buffer = nil
	}

	s.logger.Info("sinker configured",
		zap.Stringer("mode", s.mode),
		zap.Int("module_count", len(s.pkg.Modules.Modules)),
		zap.String("output_module_name", s.OutputModuleName()),
		zap.String("output_module_type", s.outputModule.Output.Type),
		zap.String("output_module_hash", s.outputModuleHash),
		zap.Stringer("client_config", (*substramsClientStringer)(s.clientConfig)),
		zap.Stringer("buffer", s.buffer),
		zap.Bool("drain_buffer_on_stop", s.drainBufferOnStop),
		zap.Stringer("block_range", s.blockRange),
		zap.Bool("infinite_retry", s.infiniteRetry),
		zap.Bool("final_blocks_only", s.finalBlocksOnly),
		zap.Bool("liveness_checker", s.livenessChecker != nil),
		zap.Duration("idle_timeout", s.idleTimeout),
	)

	return s, nil
}

type substramsClientStringer client.SubstreamsClientConfig

func (s *substramsClientStringer) String() string {
	config := (*client.SubstreamsClientConfig)(s)

	return fmt.Sprintf("%s (insecure: %t, plaintext: %t, JWT present: %t)", config.Endpoint(), config.Insecure(), config.PlainText(), config.AuthToken() != "")
}

func (s *Sinker) BlockRange() *bstream.Range {
	return s.blockRange
}

func (s *Sinker) Package() *pbsubstreams.Package {
	return s.pkg
}

func (s *Sinker) OutputModule() *pbsubstreams.Module {
	return s.outputModule
}

// OutputModuleHash returns the module output hash, can be used by consumer
// to warn if the module changed between restart of the process.
func (s *Sinker) OutputModuleHash() string {
	return s.outputModuleHash
}

func (s *Sinker) OutputModuleName() string {
	return s.outputModule.Name
}

// OutputModuleTypePrefixed returns the prefixed output module's type so the type
// will always be prefixed with "proto:".
func (s *Sinker) OutputModuleTypePrefixed() (prefixed string) {
	_, prefixed = sanitizeModuleType(s.outputModule.Output.Type)
	return
}

// OutputModuleTypeUnprefixed returns the unprefixed output module's type so the type
// will **never** be prefixed with "proto:".
func (s *Sinker) OutputModuleTypeUnprefixed() (unprefixed string) {
	unprefixed, _ = sanitizeModuleType(s.outputModule.Output.Type)
	return
}

// ClientConfig returns the the `SubstreamsClientConfig`used by this sinker instance.
func (s *Sinker) ClientConfig() *client.SubstreamsClientConfig {
	return s.clientConfig
}

// EndpointConfig returns the endpoint configuration used by this sinker instance, this is an extraction
// of the `SubstreamsClientConfig` used by this sinker instance.
func (s *Sinker) EndpointConfig() (endpoint string, plaintext bool, insecure bool) {
	return s.clientConfig.Endpoint(), s.clientConfig.PlainText(), s.clientConfig.Insecure()
}

// ApiToken returns the currently defined ApiToken sets on this sinker instance, ""
// is no api token was configured
func (s *Sinker) ApiToken() string {
	return s.clientConfig.AuthToken()
}

// LinearHandoffBlock returns the block at which the remote endpoint hands off from parallel
// (tier2) backprocessing to linear (tier1) streaming, as reported by the latest session's
// `Response_Session` message. A processed block at or beyond this height is being produced in
// linear/tier1 mode (i.e. we have caught up past the backprocessed range); blocks below it are
// replayed from backprocessed stores. Returns 0 before a session has been initialized.
func (s *Sinker) LinearHandoffBlock() uint64 {
	return s.linearHandoffBlock
}

// AwaitRun waits for [Sinker.Run] to return, or for ctx to be done, then returns the error Run ended with, if any.
// It returns right away if Run was not started.
//
// Stopping the sinker terminates it right away, while Run still has to drain the undo buffer and call the completion
// handler. A process must wait here before it exits, or it cuts that work short. A failure at that point comes too
// late to be the termination error of the sinker ([shutter.Shutter.Err]), so it is only reported here.
func (s *Sinker) AwaitRun(ctx context.Context) error {
	if !s.runStarted.Load() {
		return nil
	}

	select {
	case <-s.runDone:
		return s.runErr
	case <-ctx.Done():
		return fmt.Errorf("sinker run did not return in time: %w", ctx.Err())
	}
}

// endRun shuts the sinker down with err and keeps it for [Sinker.AwaitRun].
func (s *Sinker) endRun(err error) {
	s.runErr = err
	s.Shutdown(err)
}

// Run streams until the stop block is reached, ctx is canceled or an error occurs. It must be called only once.
func (s *Sinker) Run(ctx context.Context, cursor *Cursor, handler SinkerHandler) {
	s.runStarted.Store(true)
	defer close(s.runDone)

	s.OnTerminating(func(_ error) {
		s.logger.Info("sinker terminating")
		s.stats.Close()
	})
	s.stats.OnTerminated(func(err error) { s.Shutdown(err) })

	logEach := 15 * time.Second
	if s.logger.Core().Enabled(zap.DebugLevel) {
		logEach = 5 * time.Second
	}

	s.stats.Start(logEach)

	fields := []zap.Field{zap.Duration("stats_refresh_each", logEach)}
	if cursor != nil {
		fields = append(fields, zap.Stringer("restarting_at", cursor.Block()))
	}
	if s.adjustedEndBlock() != 0 {
		fields = append(fields, zap.String("end_at", fmt.Sprintf("#%d", s.adjustedEndBlock()-1)))
	}

	s.logger.Info("starting sinker", fields...)
	s.lastHandledCursor = cursor
	lastCursor, err := s.run(ctx, cursor, handler)

	callCompletion := false
	completionCursor := lastCursor
	var stopErr error
	if err == nil {
		s.logger.Info("substreams ended correctly, reached your stop block", zap.Stringer("last_block_seen", lastCursor.Block()))
		callCompletion = true
	} else if ctx.Err() == context.Canceled {
		callCompletion, stopErr = s.settleOnStop(ctx, handler)
		// Not the cursor of the stream: it covers blocks the handler never got if some are left in the undo buffer
		completionCursor = s.lastHandledCursor
		s.logger.Info("substreams stopped before reaching your stop block",
			zap.Stringer("last_block_seen", lastCursor.Block()),
			zap.Stringer("last_block_handled", completionCursor.Block()),
		)
	}

	if callCompletion {
		if v, ok := handler.(SinkerCompletionHandler); ok {
			s.logger.Info("substreams handler has completion callback defined, calling it")

			if err := v.HandleBlockRangeCompletion(ctx, completionCursor); err != nil {
				s.endRun(errors.Join(stopErr, fmt.Errorf("sinker completion handler error: %w", err)))
				return
			}
		}
	}

	// If the context is canceled and we are here, it we have stop running without any other error, so Shutdown without error,
	// we are not the cause of the error. We still shutdown so Sinker last stats is still printed. What failed after the
	// stop is a genuine error on the other hand.
	shutdownErr := err
	if ctx.Err() == context.Canceled {
		shutdownErr = stopErr
	}

	s.endRun(shutdownErr)
}

// settleOnStop is called once the stream is stopped. It drains the undo buffer if configured to, and returns the error
// of that. It also reports whether the handler is at a block boundary, so that what it holds can be saved with
// [Sinker.lastHandledCursor].
func (s *Sinker) settleOnStop(ctx context.Context, handler SinkerHandler) (atBlockBoundary bool, err error) {
	if !s.unhandledMessage && s.drainBufferOnStop && s.buffer != nil {
		if err = s.drainBuffer(ctx, handler); err != nil {
			err = fmt.Errorf("drain undo buffer: %w", err)
			s.logger.Error("unable to drain undo buffer", zap.Error(err))
		}
	}

	if s.unhandledMessage {
		s.logger.Warn("stopped while a message was being handled, not calling completion callback", zap.Stringer("last_block_handled", s.lastHandledCursor.Block()))
		return false, err
	}

	return true, err
}

// drainBuffer gives the blocks left in the undo buffer to the handler. The context of the stream is canceled by
// then, so the handler gets its own.
func (s *Sinker) drainBuffer(ctx context.Context, handler SinkerHandler) error {
	ctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), s.drainTimeout)
	defer cancel()

	blocks := s.buffer.Drain()
	s.logger.Info("draining undo buffer", zap.Int("block_count", len(blocks)))

	for _, block := range blocks {
		// The stream goes past the stop block to confirm the last ones, see `adjustedEndBlock`
		if s.blockRange != nil && s.blockRange.EndBlock() != nil && block.Clock.Number >= *s.blockRange.EndBlock() {
			break
		}

		// The handler might never look at its context. The blocks it accepted so far can still be saved.
		if err := ctx.Err(); err != nil {
			return fmt.Errorf("stopped before block %s: %w", blockToRef(block), err)
		}

		s.unhandledMessage = true
		if err := s.handleBlockScopedData(ctx, block, handler); err != nil {
			return err
		}
		s.unhandledMessage = false
	}

	return nil
}

// rewind gets ready to stream again from the last block or undo signal the handler accepted, after it rejected one
// with a retryable error, and returns the cursor to resume from. The cursor of the stream is past what was rejected,
// resuming from it would skip that for good. startCursor is the cursor Run was called with.
func (s *Sinker) rewind(startCursor *Cursor) *Cursor {
	if s.buffer != nil {
		var lastEmittedBlock bstream.BlockRef
		if s.lastHandledCursor != startCursor {
			lastEmittedBlock = s.lastHandledCursor.Block()
		}
		s.buffer.Reset(lastEmittedBlock)
	}

	// By returning a retryable error, the handler told that it kept nothing of what it rejected
	s.unhandledMessage = false

	s.logger.Info("handler rejected a message, streaming again from the last one it accepted", zap.Stringer("last_block_handled", s.lastHandledCursor.Block()))
	return s.lastHandledCursor
}

// handleBlockScopedData gives a block that is out of the undo buffer, if there is one, to the handler.
func (s *Sinker) handleBlockScopedData(ctx context.Context, data *pbsubstreamsrpc.BlockScopedData, handler SinkerHandler) error {
	cursor, err := NewCursor(data.Cursor)
	if err != nil {
		return fmt.Errorf("invalid received cursor, 'bstream' library in here is probably not up to date: %w", err)
	}

	var isLive *bool
	if s.livenessChecker != nil {
		isLive = &blockNotLive
		if s.livenessChecker.IsLive(data.Clock) {
			isLive = &liveBlock
		}
	}

	if err := handler.HandleBlockScopedData(ctx, data, isLive, cursor); err != nil {
		return fmt.Errorf("handle BlockScopedData message at block %s: %w", blockToRef(data), err)
	}

	s.lastHandledCursor = cursor
	return nil
}

// run streams until the stop block is reached, in which case it returns no error. It returns an error in all
// other cases, including when ctx is canceled.
func (s *Sinker) run(ctx context.Context, cursor *Cursor, handler SinkerHandler) (activeCursor *Cursor, err error) {
	activeCursor = cursor

	ssConn, closeFunc, callOpts, headers, err := client.NewSubstreamsClientConn(s.clientConfig)

	if err != nil {
		return activeCursor, fmt.Errorf("new substreams client: %w", err)
	}
	s.OnTerminating(func(_ error) { closeFunc() })

	ssClient := pbsubstreamsrpc.NewStreamClient(ssConn)

	var headersArray []string

	if len(s.extraHeaders) > 0 || headers != nil {
		if headers == nil {
			headers = make(client.Headers)
		}

		for k, v := range parseHeaders(s.extraHeaders) {
			headers[k] = v
		}

		headersArray = make([]string, 0, len(headers)*2)
		for k, v := range parseHeaders(s.extraHeaders) {
			headersArray = append(headersArray, k, v)
		}

		for k, v := range headers {
			headersArray = append(headersArray, k, v)
		}
	}

	// We will wait at max approximatively 5m before dying
	backOff := s.backOff
	s.logger.Debug("configured default backoff", zap.String("back_off", fmt.Sprintf("%#v", backOff)))

	if !s.infiniteRetry {
		s.logger.Debug("configured backoff to stop after 15 retries")
		backOff = backoff.WithMaxRetries(backOff, 15)
	}

	backOff = backoff.WithContext(backOff, ctx)

	startBlock := s.BlockRange().StartBlock()
	stopBlock := s.adjustedEndBlock()
	if activeCursor != nil && !activeCursor.IsBlank() && activeCursor.Block().Num()+1 == uint64(stopBlock) {
		s.logger.Info("current block is equal to or higher than stop block, exiting with success",
			zap.Uint64("current_block", activeCursor.Block().Num()),
			zap.Uint64("stop_block", uint64(stopBlock)))
		return activeCursor, nil
	}

	for {
		req := &pbsubstreamsrpc.Request{
			StartBlockNum:   int64(startBlock),
			StopBlockNum:    stopBlock,
			StartCursor:     activeCursor.String(),
			FinalBlocksOnly: s.finalBlocksOnly,
			Modules:         s.pkg.Modules,
			OutputModule:    s.outputModule.Name,
			ProductionMode:  s.mode == SubstreamsModeProduction,
			NoopMode:        s.NoopMode,
		}

		// Add extra headers if set
		streamCtx := ctx
		if len(headersArray) > 0 {
			streamCtx = metadata.AppendToOutgoingContext(streamCtx, headersArray...)
		}

		var receivedMessage bool
		handledBefore := s.lastHandledCursor
		activeCursor, receivedMessage, err = s.doRequest(streamCtx, activeCursor, req, ssClient, callOpts, handler)

		// If we received at least one message, we must reset the backoff. Not if the handler keeps rejecting the same
		// one though: it is received each time, so we would retry at full speed and forever.
		if receivedMessage && (!s.unhandledMessage || s.lastHandledCursor != handledBefore) {
			backOff.Reset()
		}

		if err != nil {
			if errors.Is(err, io.EOF) {
				// We must assume that receiving an `io.EOF` means the stop block was reached. This is because
				// on network that can skips block number, it's possible that we requested to stop on a block
				// number that is no in the chain meaning we will receive `io.EOF` but the last seen block before
				// it is not our block number, we must have confidence in the Substreams provider to respect the
				// protocol
				return activeCursor, nil
			}

			if ctxErr := ctx.Err(); errors.Is(ctxErr, context.Canceled) {
				s.logger.Debug("substreams encountered an error but we are currently terminating, ignoring it", zap.Error(err))
				return activeCursor, ctxErr
			}

			// Retryable or not, we increment the error counter in all those cases
			SubstreamsErrorCount.Inc()

			var retryableError *derr.RetryableError
			if errors.As(err, &retryableError) {
				s.logger.Error("substreams encountered a retryable error", zap.Error(retryableError.Unwrap()))
				if s.unhandledMessage {
					activeCursor = s.rewind(cursor)
				}

				sleepFor := backOff.NextBackOff()
				if sleepFor == backoff.Stop {
					return activeCursor, fmt.Errorf("%w: %w", ErrBackOffExpired, retryableError.Unwrap())
				}

				s.logger.Info("sleeping before re-connecting", zap.Duration("sleep", sleepFor))
				select {
				case <-time.After(sleepFor):
				case <-ctx.Done():
					return activeCursor, ctx.Err()
				}
			} else {
				// Let's not wrap the error, it's not retryable to user will see directly his own error
				return activeCursor, err
			}
		}
	}
}

// When an undo buffer is used, we most finished +N block later than real
// stop block to ensure we accumulate enough blocks to assert "finality".
func (s *Sinker) adjustedEndBlock() (endBlock uint64) {
	if s.blockRange == nil || s.blockRange.EndBlock() == nil {
		return 0
	}

	endBlock = *s.blockRange.EndBlock()
	if s.buffer != nil {
		adjusted := endBlock + uint64(s.buffer.Capacity())
		s.logger.Debug("adjusted request end block for buffer", zap.Uint64("initial", endBlock), zap.Uint64("adjusted", adjusted))
		endBlock = adjusted
	}
	return
}

func (s *Sinker) doRequest(
	ctx context.Context,
	activeCursor *Cursor,
	req *pbsubstreamsrpc.Request,
	ssClient pbsubstreamsrpc.StreamClient,
	callOpts []grpc.CallOption,
	handler SinkerHandler,
) (
	*Cursor,
	bool,
	error,
) {
	req.StartCursor = activeCursor.String()
	s.logger.Debug("launching substreams request", zap.Int64("start_block", req.StartBlockNum), zap.Stringer("cursor", activeCursor))
	receivedMessage := false

	stream, err := ssClient.Blocks(ctx, req, callOpts...)
	if err != nil {
		return activeCursor, receivedMessage, retryable(fmt.Errorf("call sf.substreams.rpc.v2.Stream/Blocks: %w", err))
	}

	for {
		if s.tracer.Enabled() {
			s.logger.Debug("substreams waiting to receive message", zap.Stringer("cursor", activeCursor))
		}

		resp, err := receiveWithTimeout(stream, s.idleTimeout)
		if err != nil {
			if errors.Is(err, io.EOF) {
				return activeCursor, receivedMessage, err
			}

			if dgrpcError := dgrpc.AsGRPCError(err); dgrpcError != nil {
				switch dgrpcError.Code() {
				case codes.Unauthenticated:
					return activeCursor, receivedMessage, fmt.Errorf("stream failure: %w", err)

				case codes.InvalidArgument:
					return activeCursor, receivedMessage, fmt.Errorf("stream invalid: %w", err)

				}
			}

			return activeCursor, receivedMessage, retryable(err)
		}

		receivedMessage = true
		s.unhandledMessage = true
		MessageSizeBytes.AddInt(proto.Size(resp))

		switch r := resp.Message.(type) {
		case *pbsubstreamsrpc.Response_Progress:
			msg := r.Progress
			var totalProcessedBlocks uint64

			latestEndBlockPerStage := make(map[uint32]uint64)
			jobsPerStage := make(map[uint32]uint64)

			for _, j := range msg.RunningJobs {
				totalProcessedBlocks += j.ProgressBlocks
				jobEndBlock := j.StartBlock + j.ProgressBlocks
				if prevEndBlock, ok := latestEndBlockPerStage[j.Stage]; !ok || jobEndBlock > prevEndBlock {
					latestEndBlockPerStage[j.Stage] = jobEndBlock
				}
				jobsPerStage[j.Stage]++
			}
			for k, val := range latestEndBlockPerStage {
				ProgressMessageLastBlock.SetUint64(val, stageString(k))
			}
			for k, val := range jobsPerStage {
				ProgressMessageRunningJobs.SetUint64(val, stageString(k))
			}

			stagesModules := make(map[int][]string)
			for i, stage := range msg.Stages {
				stagesModules[i] = stage.Modules
				for j, r := range stage.CompletedRanges {
					if s.mode == SubstreamsModeProduction && i == len(msg.Stages)-1 { // last stage in production is a mapper. There may be "completed ranges" below the one that includes our start_block
						if s.requestActiveStartBlock <= r.StartBlock && r.EndBlock >= s.requestActiveStartBlock {
							ProgressMessageLastContiguousBlock.SetUint64(r.EndBlock, stageString(uint32(i)))
						}
					} else {
						if j == 0 {
							ProgressMessageLastContiguousBlock.SetUint64(r.EndBlock, stageString(uint32(i)))
						}
					}
					totalProcessedBlocks += (r.EndBlock - r.StartBlock)
				}
			}

			ProgressMessageCount.Inc()
			// The returned value from the server gives an overview of the current progress and not the delta
			// since the last message. Since the server is the source of truth, we just set the value directly.
			ProgressMessageTotalProcessedBlocks.SetUint64(totalProcessedBlocks)

			if s.tracer.Enabled() {
				s.logger.Debug("received response Progress", zap.Reflect("progress", r))
			}

		case *pbsubstreamsrpc.Response_BlockScopedData:
			block := bstream.NewBlockRef(r.BlockScopedData.Clock.Id, r.BlockScopedData.Clock.Number)
			moduleOutput := r.BlockScopedData.Output

			if s.tracer.Enabled() {
				s.logger.Debug("received response BlockScopedData", zap.Stringer("at", block), zap.String("module_name", moduleOutput.Name), zap.Int("payload_bytes", len(moduleOutput.MapOutput.Value)))
			}

			// We record our stats before the buffer action, so user sees state of "stream" and not state of buffer
			s.stats.RecordBlock(block)
			s.stats.RecordBlockTime(r.BlockScopedData.Clock.Timestamp.AsTime())
			HeadBlockNumber.SetUint64(block.Num())
			HeadBlockTimeDrift.SetBlockTime(r.BlockScopedData.Clock.Timestamp.AsTime())
			DataMessageCount.Inc()
			DataMessageSizeBytes.AddInt(proto.Size(r.BlockScopedData))
			BackprocessingCompletion.SetUint64(1)

			cursor, err := NewCursor(r.BlockScopedData.Cursor)
			if err != nil {
				return activeCursor, receivedMessage, fmt.Errorf("invalid received cursor, 'bstream' library in here is probably not up to date: %w", err)
			}

			activeCursor = cursor

			var dataToProcess []*pbsubstreamsrpc.BlockScopedData
			if s.buffer == nil {
				// No buffering, process directly
				dataToProcess = []*pbsubstreamsrpc.BlockScopedData{r.BlockScopedData}
			} else {
				dataToProcess, err = s.buffer.HandleBlockScopedData(r.BlockScopedData)
				if err != nil {
					return activeCursor, receivedMessage, fmt.Errorf("buffer add block data: %w", err)
				}
			}

			for _, blockScopedData := range dataToProcess {
				if err := s.handleBlockScopedData(ctx, blockScopedData, handler); err != nil {
					return activeCursor, receivedMessage, err
				}
			}

		case *pbsubstreamsrpc.Response_BlockUndoSignal:
			undoSignal := r.BlockUndoSignal
			block := bstream.NewBlockRef(undoSignal.LastValidBlock.Id, undoSignal.LastValidBlock.Number)

			if s.tracer.Enabled() {
				s.logger.Debug("received response BlockUndoSignal", zap.Stringer("last_valid_block", block), zap.String("last_valid_cursor", undoSignal.LastValidCursor))
			}

			cursor, err := NewCursor(undoSignal.LastValidCursor)
			if err != nil {
				return activeCursor, receivedMessage, fmt.Errorf("invalid received cursor, 'bstream' library in here is probably not up to date: %w", err)
			}

			activeCursor = cursor

			// We record our stats before the buffer action, so user sees state of "stream" and not state of buffer
			s.stats.RecordBlock(block)
			UndoMessageCount.Inc()
			HeadBlockNumber.SetUint64(block.Num())
			// We don't have the block time in undo case for now, so we don't change it

			if s.buffer == nil {
				if err := handler.HandleBlockUndoSignal(ctx, r.BlockUndoSignal, activeCursor); err != nil {
					return activeCursor, receivedMessage, fmt.Errorf("handle BlockUndoSignal: %w", err)
				}
				s.lastHandledCursor = activeCursor
			} else {
				if s.buffer.lastEmittedBlock == nil && s.lastHandledCursor.Block().Num() > block.Num() {
					s.logger.Warn("undo signal goes below a block handled by a previous run, the undo buffer cannot revert it",
						zap.Stringer("last_valid_block", block),
						zap.Stringer("last_block_handled", s.lastHandledCursor.Block()),
					)
				}

				// In the case of dealing with an undo buffer, it's expected that a fork will never
				// go beyong the first block in the buffer because if it does, `s.buffer.HandleBlockUndoSignal` here
				// returns an error.
				//
				// This means ultimately that we expect to never call the downstream `BlockUndoSignalHandler` function.
				err = s.buffer.HandleBlockUndoSignal(r.BlockUndoSignal)
				if err != nil {
					return activeCursor, receivedMessage, fmt.Errorf("buffer undo block: %w", err)
				}
			}

		case *pbsubstreamsrpc.Response_DebugSnapshotData, *pbsubstreamsrpc.Response_DebugSnapshotComplete:
			s.logger.Warn("received debug snapshot message, there is no reason to receive those here", zap.Reflect("message", r))

		case *pbsubstreamsrpc.Response_Session:
			s.logger.Info("session initialized with remote endpoint",
				zap.Uint64("max_parallel_workers", r.Session.MaxParallelWorkers),
				zap.Uint64("linear_handoff_block", r.Session.LinearHandoffBlock),
				zap.Uint64("resolved_start_block", r.Session.ResolvedStartBlock),
				zap.String("trace_id", r.Session.TraceId),
			)
			s.requestActiveStartBlock = r.Session.ResolvedStartBlock
			s.linearHandoffBlock = r.Session.LinearHandoffBlock

		default:
			s.logger.Info("received unknown type of message", zap.Reflect("message", r))
			UnknownMessageCount.Inc()
		}

		s.unhandledMessage = false
	}
}

func stageString(i uint32) string {
	return fmt.Sprintf("stage %d", i)
}

func retryable(err error) error {
	return derr.NewRetryableError(err)
}

// receiveWithTimeout is a generic helper to receive a message from any gRPC stream with timeout handling.
// R represents the response type that will be returned by the stream.
func receiveWithTimeout[R any](
	stream interface{ Recv() (R, error) },
	timeout time.Duration,
) (R, error) {
	if timeout <= 0 {
		return stream.Recv()
	}
	ctx, cancel := context.WithTimeout(context.Background(), timeout)
	defer cancel()

	type recvResult struct {
		resp R
		err  error
	}

	recvCh := make(chan recvResult, 1)
	go func() {
		resp, err := stream.Recv()
		select {
		case <-ctx.Done():
			return
		default:
			recvCh <- recvResult{resp, err}
		}
	}()

	select {
	case result := <-recvCh:
		return result.resp, result.err
	case <-ctx.Done():
		var zero R
		return zero, fmt.Errorf("idle timeout exceeded: no message received within %v", timeout)
	}
}

var (
	liveBlock    bool = true
	blockNotLive bool = false
)

func parseHeaders(headers []string) map[string]string {
	if headers == nil {
		return nil
	}

	result := make(map[string]string)
	for _, header := range headers {
		parts := strings.Split(header, ":")
		if len(parts) != 2 {
			log.Fatalf("invalid header format: %s", header)
		}
		result[strings.TrimSpace(parts[0])] = strings.TrimSpace(parts[1])
	}
	return result
}
