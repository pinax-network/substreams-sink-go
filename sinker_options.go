package sink

import (
	"time"

	"github.com/cenkalti/backoff/v4"
	"github.com/streamingfast/bstream"
)

type Option func(s *Sinker)

// WithBlockDataBuffer creates a buffer of block data which is used to handle undo fork steps.
//
// Ensure that this buffer is large enough to capture all block reorganizations.
// If the buffer is too small, the sinker will not be able to handle the reorganization and will error if an undo is received for a block which has already been returned to the sink.
// If the buffer is too large, the sinker will take more time than necessary to write data to the sink.
//
// If the sink is configured to handle irreversible blocks, the default buffer size is 12. If
// you pass 0, block data buffer will be disabled completely.
func WithBlockDataBuffer(bufferSize int) Option {
	return func(s *Sinker) {
		if bufferSize == 0 {
			s.buffer = nil
		} else {
			s.buffer = newBlockDataBuffer(bufferSize)
		}
	}
}

// WithDrainUndoBufferOnStop hands the blocks still held in the undo buffer (see [WithBlockDataBuffer]) to the
// handler when the sinker is stopped, i.e. when the context given to [Sinker.Run] is canceled. It has no effect
// without an undo buffer, nor when the stream ends by itself at its stop block.
//
// The cursor given to [SinkerCompletionHandler] is then the one of the last block received. A Substreams server
// saves its stores at about that block when the client disconnects, and only a request that resumes from that exact
// block can reuse them. Without this option the cursor is behind by the size of the buffer, so it never matches.
//
// The drained blocks have not been confirmed by enough blocks. If one of them is forked out while the sinker is
// down, the next run receives an undo signal for a block it did not emit itself: the undo buffer cannot revert it
// and only logs a warning. [Sinker.AwaitRun] returns the error if the handler rejects a drained block, or if it takes
// more than 10s to handle them. Use this only if your sink tolerates up to a buffer's worth of forked blocks in that case.
func WithDrainUndoBufferOnStop() Option {
	return func(s *Sinker) {
		s.drainBufferOnStop = true
	}
}

// WithInfiniteRetry remove the maximum retry limit of 15 (hard-coded right now)
// which spans approximatively 5m so that retry is perform indefinitely without
// never exiting the process.
func WithInfiniteRetry() Option {
	return func(s *Sinker) {
		s.infiniteRetry = true
	}
}

// WithFinalBlocksOnly configures the [Sinker] to only stream Substreams output that
// is considered final by the Substreams backend server.
//
// This means that `WithBlockDataBuffer` if used is discarded and [BlockUndoSignalHandler]
// will never be called.
func WithFinalBlocksOnly() Option {
	return func(s *Sinker) {
		s.buffer = nil
		s.finalBlocksOnly = true
	}
}

// WithRetryBackoff configures the [Sinker] to which itself configurs the Substreams
// gRPC stream to only send [pbsubstreamsrpc.BlockScopedData] once the block is final, this
// means that `WithBlockDataBuffer` if used has is discarded and [BlockUndoSignalHandler]
// will never be called.
func WithRetryBackOff(backOff backoff.BackOff) Option {
	return func(s *Sinker) {
		s.backOff = backOff
	}
}

// WithLivenessChecker configures a [LivnessCheck] on the [Sinker] instance.
//
// By configuring a liveness checker, the [MessageContext] received by [BlockScopedDataHandler]
// and [BlockUndoSignalHandler] will have the field [MessageContext.IsLive] properly populated.
func WithLivenessChecker(livenessChecker LivenessChecker) Option {
	return func(s *Sinker) {
		s.livenessChecker = livenessChecker
	}
}

// WithBlockRange configures the [Sinker] instance to only stream for the range specified. If
// there is no range specified on the [Sinker], the [Sinker] is going to sink automatically
// from module's start block to live never ending.
func WithBlockRange(blockRange *bstream.Range) Option {
	return func(s *Sinker) {
		s.blockRange = blockRange
	}
}

// WithExtraHeaders configures the [Sinker] instance to send extra headers to the Substreams
// backend server.
func WithExtraHeaders(headers []string) Option {
	return func(s *Sinker) {
		s.extraHeaders = headers
	}
}

// WithAgent configures the [Sinker] instance to use a custom agent string when
// connecting to the Substreams backend server. Otherwise, the default agent
// string is used.
func WithAgent(agent string) Option {
	return func(s *Sinker) {
		s.agent = agent
	}
}

// WithIdleTimeout configures the [Sinker] instance to automatically
// reconnect if no gRPC messages are received within the specified duration.
// Pass 0 to disable this feature (the default behavior).
func WithIdleTimeout(timeout time.Duration) Option {
	return func(s *Sinker) {
		s.idleTimeout = timeout
	}
}
