package sink

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net"
	"sync/atomic"
	"testing"
	"time"

	"github.com/cenkalti/backoff/v4"
	"github.com/streamingfast/bstream"
	"github.com/streamingfast/derr"
	"github.com/streamingfast/dmetrics"
	"github.com/streamingfast/substreams/client"
	pbsubstreamsrpc "github.com/streamingfast/substreams/pb/sf/substreams/rpc/v2"
	pbsubstreams "github.com/streamingfast/substreams/pb/sf/substreams/v1"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/types/known/anypb"
	"google.golang.org/protobuf/types/known/timestamppb"
)

func TestSinker_StopPassesTheCursorOfTheLastHandledBlock(t *testing.T) {
	// Blocks 3 to 5 are still in the undo buffer when the sinker is stopped
	run := startStopTest(t, stopTest{messages: blocks(1, 5)}, WithBlockDataBuffer(3))
	run.stop()

	assert.Equal(t, []uint64{1, 2}, run.handler.blocks)
	assert.Equal(t, []uint64{2}, run.handler.completions, "blocks 3 to 5 never reached the handler, the cursor must not cover them")
	assert.NoError(t, run.sinker.Err())
}

func TestSinker_StopWithoutUndoBuffer(t *testing.T) {
	// The drain option changes nothing without a buffer
	run := startStopTest(t, stopTest{messages: blocks(1, 5)}, WithDrainUndoBufferOnStop())
	run.stop()

	assert.Equal(t, []uint64{1, 2, 3, 4, 5}, run.handler.blocks)
	assert.Equal(t, []uint64{5}, run.handler.completions)
}

func TestSinker_StopDrainsUndoBuffer(t *testing.T) {
	run := startStopTest(t, stopTest{messages: blocks(1, 5)}, WithBlockDataBuffer(3), WithDrainUndoBufferOnStop())
	run.stop()

	assert.Equal(t, []uint64{1, 2, 3, 4, 5}, run.handler.blocks)
	assert.Equal(t, []uint64{5}, run.handler.completions, "the cursor is the one of the last block received")
	assert.Equal(t, []error{nil, nil, nil, nil, nil}, run.handler.contextErrs, "drained blocks come with a usable context")
	assert.NoError(t, run.sinker.Err())
}

func TestSinker_StopDoesNotDrainUndoneBlocks(t *testing.T) {
	messages := append(blocks(1, 5), undoTo(3))
	run := startStopTest(t, stopTest{messages: messages}, WithBlockDataBuffer(3), WithDrainUndoBufferOnStop())
	run.stop()

	assert.Equal(t, []uint64{1, 2, 3}, run.handler.blocks)
	assert.Equal(t, []uint64{3}, run.handler.completions)
}

func TestSinker_StopDoesNotDrainPastTheStopBlock(t *testing.T) {
	// With a buffer of 3, the stream goes on up to block 6 to confirm block 3, the last of the range
	run := startStopTest(t, stopTest{messages: blocks(1, 5)},
		WithBlockRange(bstream.NewRangeExcludingEnd(1, 4)), WithBlockDataBuffer(3), WithDrainUndoBufferOnStop(),
	)
	run.stop()

	assert.Equal(t, []uint64{1, 2, 3}, run.handler.blocks)
	assert.Equal(t, []uint64{3}, run.handler.completions)
}

func TestSinker_StopWhileHandlingABlock(t *testing.T) {
	// The stop interrupts the handler, blocked on block 2: it may hold part of it. Draining blocks 3 to 5 on top of
	// that, or saving a cursor, would skip the rest of block 2.
	handling := make(chan struct{})
	run := startStopTest(t, stopTest{messages: blocks(1, 5), onBlock: func(ctx context.Context, num uint64) error {
		if num != 2 {
			return nil
		}
		close(handling)
		<-ctx.Done()
		return fmt.Errorf("flush: %w", ctx.Err())
	}}, WithBlockDataBuffer(3), WithDrainUndoBufferOnStop())
	<-handling
	run.cancel()
	run.wait()

	assert.Equal(t, []uint64{1}, run.handler.blocks)
	assert.Empty(t, run.handler.completions)
	assert.NoError(t, run.sinker.Err(), "caused by the stop, not a failure")
}

func TestSinker_StopFailsToDrain(t *testing.T) {
	run := startStopTest(t, stopTest{messages: blocks(1, 5), onBlock: func(_ context.Context, num uint64) error {
		if num == 4 {
			return errors.New("refused")
		}
		return nil
	}}, WithBlockDataBuffer(3), WithDrainUndoBufferOnStop())
	run.stop()

	assert.Equal(t, []uint64{1, 2, 3}, run.handler.blocks)
	assert.Empty(t, run.handler.completions, "the handler may hold part of block 4")
	assert.ErrorContains(t, run.sinker.AwaitRun(context.Background()), "refused")
}

func TestSinker_StopReportsWhatFailsAfterTheShutdown(t *testing.T) {
	// On a signal, an application shuts the sinker down by itself. Its termination error is set by then.
	refuse := func(refused uint64) func(context.Context, uint64) error {
		return func(_ context.Context, num uint64) error {
			if num == refused {
				return errors.New("refused")
			}
			return nil
		}
	}

	tests := []struct {
		name      string
		test      stopTest
		expectErr string
	}{
		{"drained block", stopTest{messages: blocks(1, 5), onBlock: refuse(4)}, "refused"},
		{"completion", stopTest{messages: blocks(1, 5), completionErr: errors.New("not saved")}, "not saved"},
		{"nothing", stopTest{messages: blocks(1, 5)}, ""},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			run := startStopTest(t, test.test, WithBlockDataBuffer(3), WithDrainUndoBufferOnStop())
			run.waitForMessages()
			run.cancel()
			run.sinker.Shutdown(nil)

			err := run.sinker.AwaitRun(context.Background())
			assert.NoError(t, run.sinker.Err())
			if test.expectErr == "" {
				assert.NoError(t, err)
			} else {
				assert.ErrorContains(t, err, test.expectErr)
			}
		})
	}
}

func TestSinker_StopDrainsWithinItsTimeout(t *testing.T) {
	// The handler does not look at its context, and is still on block 4 when the time is up
	run := startStopTest(t, stopTest{messages: blocks(1, 5), onBlock: func(ctx context.Context, num uint64) error {
		if num == 4 {
			<-ctx.Done()
		}
		return nil
	}}, WithBlockDataBuffer(3), WithDrainUndoBufferOnStop(), func(s *Sinker) { s.drainTimeout = 50 * time.Millisecond })
	run.stop()

	assert.Equal(t, []uint64{1, 2, 3, 4}, run.handler.blocks, "block 5 must not be given to the handler")
	assert.Equal(t, []uint64{4}, run.handler.completions, "what it accepted can be saved")
	assert.ErrorIs(t, run.sinker.AwaitRun(context.Background()), context.DeadlineExceeded)
}

func TestSinker_AwaitRun(t *testing.T) {
	handling, release := make(chan struct{}), make(chan struct{})
	run := startStopTest(t, stopTest{messages: blocks(1, 1), onBlock: func(context.Context, uint64) error {
		close(handling)
		<-release
		return nil
	}})
	<-handling

	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	assert.ErrorIs(t, run.sinker.AwaitRun(ctx), context.Canceled, "Run has not returned")

	close(release)
	run.stop()
	assert.NoError(t, run.sinker.AwaitRun(context.Background()))

	assert.NoError(t, (&Sinker{}).AwaitRun(context.Background()), "Run not started")
}

func TestSinker_StopBlockReachedDoesNotDrain(t *testing.T) {
	// The stream ends by itself: same blocks and cursor with or without the option
	for _, options := range [][]Option{nil, {WithDrainUndoBufferOnStop()}} {
		run := startStopTest(t, stopTest{messages: blocks(1, 6), end: true},
			append(options, WithBlockRange(bstream.NewRangeExcludingEnd(1, 4)), WithBlockDataBuffer(3))...,
		)
		run.wait()

		assert.Equal(t, []uint64{1, 2, 3}, run.handler.blocks)
		assert.Equal(t, []uint64{6}, run.handler.completions)
	}
}

func TestSinker_StopDuringReconnectBackOff(t *testing.T) {
	run := startStopTest(t, stopTest{messages: blocks(1, 5), fail: true},
		WithBlockDataBuffer(3), WithDrainUndoBufferOnStop(), WithRetryBackOff(backoff.NewConstantBackOff(time.Hour)),
	)
	// Leave it the time to get the failure and wait for the back off
	time.Sleep(200 * time.Millisecond)
	run.stop()

	assert.Equal(t, []uint64{1, 2, 3, 4, 5}, run.handler.blocks)
	assert.Equal(t, []uint64{5}, run.handler.completions)
}

func TestSinker_HandlerEOFIsFatal(t *testing.T) {
	run := startStopTest(t, stopTest{
		messages: blocks(1, 5),
		onBlock: func(_ context.Context, num uint64) error {
			if num == 2 {
				return fmt.Errorf("read payload: %w", io.EOF)
			}
			return nil
		},
	}, WithBlockDataBuffer(3))
	run.wait()

	assert.ErrorIs(t, run.sinker.AwaitRun(context.Background()), io.EOF)
	assert.Equal(t, []uint64{1}, run.handler.blocks)
	assert.Empty(t, run.handler.completions)
}

func TestSinker_RetriesHandlerEOF(t *testing.T) {
	rejected := false
	run := startStopTest(t, stopTest{
		messages: blocks(1, 5),
		end:      true,
		reconnected: func(from uint64) []*pbsubstreamsrpc.Response {
			return blocks(from+1, 5)
		},
		onBlock: func(_ context.Context, num uint64) error {
			if num == 2 && !rejected {
				rejected = true
				return derr.NewRetryableError(io.EOF)
			}
			return nil
		},
	}, WithRetryBackOff(backoff.NewConstantBackOff(time.Millisecond)))
	run.wait()

	assert.NoError(t, run.sinker.AwaitRun(context.Background()))
	assert.Equal(t, []uint64{1, 2, 3, 4, 5}, run.handler.blocks)
	assert.Equal(t, []uint64{5}, run.handler.completions)
}

func TestSinker_CancelsRejectedStreamDuringBackOff(t *testing.T) {
	streamClosed := make(chan struct{})
	run := startStopTest(t, stopTest{
		messages:     blocks(1, 1),
		streamClosed: streamClosed,
		onBlock: func(context.Context, uint64) error {
			return derr.NewRetryableError(errors.New("try again"))
		},
	}, WithRetryBackOff(backoff.NewConstantBackOff(time.Hour)))

	// The server must see the RPC end while Run is still waiting to retry.
	select {
	case <-streamClosed:
	case <-run.done:
		t.Fatal("sinker stopped instead of retrying")
	case <-time.After(5 * time.Second):
		t.Fatal("rejected stream remained open during backoff")
	}
	run.cancel()
	run.wait()
	assert.NoError(t, run.sinker.AwaitRun(context.Background()))
}

func TestSinker_RetriesABlockTheHandlerRejected(t *testing.T) {
	tests := []struct {
		name              string
		options           []Option
		rejected          uint64
		resent            uint64 // last block sent by the second session, 0 for none
		expectResumeFrom  uint64
		expectBlocks      []uint64
		expectCompletions []uint64
	}{
		// Receiving block 5 takes block 2 out of the buffer, which holds blocks 3 to 5 when it is rejected
		{"stopped as the second session starts", []Option{WithBlockDataBuffer(3), WithDrainUndoBufferOnStop()}, 2, 0, 1, []uint64{1}, []uint64{1}},
		{"stopped as the second session starts, no drain", []Option{WithBlockDataBuffer(3)}, 2, 0, 1, []uint64{1}, []uint64{1}},
		{"stopped once blocks are sent again", []Option{WithBlockDataBuffer(3), WithDrainUndoBufferOnStop()}, 2, 5, 1, []uint64{1, 2, 3, 4, 5}, []uint64{5}},
		{"stopped once blocks are sent again, no drain", []Option{WithBlockDataBuffer(3)}, 2, 5, 1, []uint64{1, 2}, []uint64{2}},
		{"first block", []Option{WithBlockDataBuffer(3), WithDrainUndoBufferOnStop()}, 1, 4, 0, []uint64{1, 2, 3, 4}, []uint64{4}},
		{"no undo buffer", nil, 3, 5, 2, []uint64{1, 2, 3, 4, 5}, []uint64{5}},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			resumedFrom := make(chan uint64, 1)
			rejected := false
			run := startStopTest(t, stopTest{
				messages: blocks(1, 5),
				reconnected: func(from uint64) []*pbsubstreamsrpc.Response {
					resumedFrom <- from
					return blocks(from+1, test.resent)
				},
				onBlock: func(_ context.Context, num uint64) error {
					if num == test.rejected && !rejected {
						rejected = true
						return derr.NewRetryableError(errors.New("try again"))
					}
					return nil
				},
			}, append(test.options, WithRetryBackOff(backoff.NewConstantBackOff(time.Millisecond)))...)
			run.stop()

			assert.Equal(t, test.expectResumeFrom, <-resumedFrom)
			assert.Equal(t, test.expectBlocks, run.handler.blocks)
			assert.Equal(t, test.expectCompletions, run.handler.completions)
		})
	}
}

func TestSinker_ForkAfterARejectedBlock(t *testing.T) {
	// Block 2 left the buffer but was rejected, and is forked out by the time the stream restarts: there is nothing to
	// revert, the undo must not be taken for one of a block already given to the handler.
	rejected := false
	run := startStopTest(t, stopTest{
		messages: blocks(1, 5),
		reconnected: func(uint64) []*pbsubstreamsrpc.Response {
			return append([]*pbsubstreamsrpc.Response{undoTo(1)}, blocks(2, 5)...)
		},
		onBlock: func(_ context.Context, num uint64) error {
			if num == 2 && !rejected {
				rejected = true
				return derr.NewRetryableError(errors.New("try again"))
			}
			return nil
		},
	}, WithBlockDataBuffer(3), WithRetryBackOff(backoff.NewConstantBackOff(time.Millisecond)))
	run.stop()

	assert.Equal(t, []uint64{1, 2}, run.handler.blocks)
	assert.NoError(t, run.sinker.AwaitRun(context.Background()))
}

func TestSinker_GivesUpOnABlockAlwaysRejected(t *testing.T) {
	attempts := 0
	run := startStopTest(t, stopTest{
		messages:    blocks(1, 5),
		reconnected: func(from uint64) []*pbsubstreamsrpc.Response { return blocks(from+1, 5) },
		onBlock: func(_ context.Context, num uint64) error {
			if num == 3 {
				attempts++
				return derr.NewRetryableError(errors.New("try again"))
			}
			return nil
		},
	}, WithRetryBackOff(backoff.NewConstantBackOff(time.Millisecond)))
	run.wait()

	assert.Equal(t, []uint64{1, 2}, run.handler.blocks)
	// The first rejection comes with blocks 1 and 2 accepted, which resets the count of 15 retries
	assert.Equal(t, 16, attempts)
	assert.ErrorIs(t, run.sinker.AwaitRun(context.Background()), ErrBackOffExpired)
	assert.Empty(t, run.handler.completions)
}

type stopTest struct {
	// messages are sent as soon as the stream starts. It then stays open, unless end or fail is set.
	messages []*pbsubstreamsrpc.Response
	end      bool
	fail     bool
	// reconnected, if set, is called with the block to resume from when the sinker reconnects, and returns the
	// messages to send instead.
	reconnected func(from uint64) []*pbsubstreamsrpc.Response
	// onBlock is called for each block given to the handler, which accepts it if it returns nil.
	onBlock       func(ctx context.Context, num uint64) error
	completionErr error
	// streamClosed is closed when the server finishes the first request.
	streamClosed chan struct{}
}

type stopTestRun struct {
	t        *testing.T
	sinker   *Sinker
	handler  *recordingHandler
	cancel   context.CancelFunc
	done     chan struct{}
	progress uint64
}

// startStopTest runs a sinker against a gRPC server that behaves as described by test.
func startStopTest(t *testing.T, test stopTest, opts ...Option) *stopTestRun {
	t.Helper()

	listener, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)
	server := grpc.NewServer()
	pbsubstreamsrpc.RegisterStreamServer(server, &stopTestServer{test: test})
	go server.Serve(listener)
	t.Cleanup(server.Stop)

	module := &pbsubstreams.Module{Name: "map_out", Output: &pbsubstreams.Module_Output{Type: "proto:test"}}
	pkg := &pbsubstreams.Package{Modules: &pbsubstreams.Modules{Modules: []*pbsubstreams.Module{module}}}
	config := client.NewSubstreamsClientConfig(client.SubstreamsClientConfigOptions{Endpoint: listener.Addr().String(), PlainText: true})

	sinker, err := New(SubstreamsModeProduction, false, pkg, module, nil, config, zlog, tracer,
		append([]Option{WithBlockRange(bstream.NewOpenRange(1))}, opts...)...,
	)
	require.NoError(t, err)

	ctx, cancel := context.WithCancel(context.Background())
	t.Cleanup(cancel)

	run := &stopTestRun{
		t:        t,
		sinker:   sinker,
		handler:  &recordingHandler{onBlock: test.onBlock, completionErr: test.completionErr},
		cancel:   cancel,
		done:     make(chan struct{}),
		progress: progressMessageCount(),
	}
	go func() {
		defer close(run.done)
		sinker.Run(ctx, NewBlankCursor(), run.handler)
	}()
	return run
}

// stop stops the sinker once it has handled all the messages, and waits for it to return.
func (r *stopTestRun) stop() {
	r.t.Helper()

	r.waitForMessages()
	r.cancel()
	r.wait()
}

func (r *stopTestRun) waitForMessages() {
	r.t.Helper()

	// Messages are handled one at a time and the server sends a progress message last
	require.Eventually(r.t, func() bool { return progressMessageCount() > r.progress }, time.Minute, time.Millisecond)
}

func (r *stopTestRun) wait() {
	r.t.Helper()

	select {
	case <-r.done:
	case <-time.After(time.Minute):
		r.t.Fatal("sinker did not return")
	}
}

func progressMessageCount() uint64 {
	return dmetrics.NewValueFromMetric(ProgressMessageCount, "msg").ValueUint()
}

type stopTestServer struct {
	test     stopTest
	sessions atomic.Int32
}

func (s *stopTestServer) Blocks(request *pbsubstreamsrpc.Request, stream grpc.ServerStreamingServer[pbsubstreamsrpc.Response]) error {
	messages := s.test.messages
	session := s.sessions.Add(1)
	if session == 1 && s.test.streamClosed != nil {
		defer close(s.test.streamClosed)
	}
	if session > 1 && s.test.reconnected != nil {
		messages = s.test.reconnected(MustNewCursor(request.StartCursor).Block().Num())
	}

	progress := &pbsubstreamsrpc.Response{Message: &pbsubstreamsrpc.Response_Progress{Progress: &pbsubstreamsrpc.ModulesProgress{}}}
	for _, message := range append(messages, progress) {
		if err := stream.Send(message); err != nil {
			return err
		}
	}

	switch {
	case s.test.end:
		return nil
	case s.test.fail:
		return status.Error(codes.Unavailable, "endpoint is shutting down, please reconnect")
	}
	<-stream.Context().Done()
	return stream.Context().Err()
}

type recordingHandler struct {
	onBlock       func(ctx context.Context, num uint64) error
	completionErr error

	blocks      []uint64
	contextErrs []error
	completions []uint64
}

func (h *recordingHandler) HandleBlockScopedData(ctx context.Context, data *pbsubstreamsrpc.BlockScopedData, _ *bool, cursor *Cursor) error {
	if cursor.Block().Num() != data.Clock.Number {
		return fmt.Errorf("block %d comes with the cursor of block %d", data.Clock.Number, cursor.Block().Num())
	}
	if h.onBlock != nil {
		if err := h.onBlock(ctx, data.Clock.Number); err != nil {
			return err
		}
	}

	h.blocks = append(h.blocks, data.Clock.Number)
	h.contextErrs = append(h.contextErrs, ctx.Err())
	return nil
}

func (h *recordingHandler) HandleBlockUndoSignal(context.Context, *pbsubstreamsrpc.BlockUndoSignal, *Cursor) error {
	return nil
}

func (h *recordingHandler) HandleBlockRangeCompletion(_ context.Context, cursor *Cursor) error {
	h.completions = append(h.completions, cursor.Block().Num())
	return h.completionErr
}

func blocks(from, to uint64) (out []*pbsubstreamsrpc.Response) {
	for num := from; num <= to; num++ {
		out = append(out, &pbsubstreamsrpc.Response{Message: &pbsubstreamsrpc.Response_BlockScopedData{BlockScopedData: &pbsubstreamsrpc.BlockScopedData{
			Output: &pbsubstreamsrpc.MapModuleOutput{Name: "map_out", MapOutput: &anypb.Any{}},
			Clock:  &pbsubstreams.Clock{Id: fmt.Sprintf("%da", num), Number: num, Timestamp: timestamppb.Now()},
			Cursor: opaqueCursor(num),
		}}})
	}
	return out
}

func undoTo(num uint64) *pbsubstreamsrpc.Response {
	return &pbsubstreamsrpc.Response{Message: &pbsubstreamsrpc.Response_BlockUndoSignal{BlockUndoSignal: &pbsubstreamsrpc.BlockUndoSignal{
		LastValidBlock:  &pbsubstreams.BlockRef{Id: fmt.Sprintf("%da", num), Number: num},
		LastValidCursor: opaqueCursor(num),
	}}}
}

func opaqueCursor(num uint64) string {
	block := bstream.NewBlockRef(fmt.Sprintf("%da", num), num)
	return (&bstream.Cursor{Step: bstream.StepNew, Block: block, HeadBlock: block, LIB: bstream.NewBlockRef("0a", 0)}).ToOpaque()
}
