package sink

import (
	"context"
	"errors"
	"fmt"
	"net"
	"testing"
	"time"

	"github.com/cenkalti/backoff/v4"
	"github.com/streamingfast/bstream"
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

type stopTest struct {
	// messages are sent as soon as the stream starts. It then stays open, unless end or fail is set.
	messages []*pbsubstreamsrpc.Response
	end      bool
	fail     bool
	// onBlock is called for each block given to the handler, which accepts it if it returns nil.
	onBlock func(ctx context.Context, num uint64) error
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
		handler:  &recordingHandler{onBlock: test.onBlock},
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

	// Messages are handled one at a time and the server sends a progress message last
	require.Eventually(r.t, func() bool { return progressMessageCount() > r.progress }, time.Minute, time.Millisecond)
	r.cancel()
	r.wait()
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
	test stopTest
}

func (s *stopTestServer) Blocks(_ *pbsubstreamsrpc.Request, stream grpc.ServerStreamingServer[pbsubstreamsrpc.Response]) error {
	progress := &pbsubstreamsrpc.Response{Message: &pbsubstreamsrpc.Response_Progress{Progress: &pbsubstreamsrpc.ModulesProgress{}}}
	for _, message := range append(s.test.messages, progress) {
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
	onBlock func(ctx context.Context, num uint64) error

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
	return nil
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
