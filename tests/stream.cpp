#include <rstd/test/gtest.hpp>
import liwebsocketo;

using namespace rstd::prelude;
using namespace rstd::literals;
using namespace liwebsocketo;
using rstd::async::coro;
using rstd::bytes::Bytes;
using rstd::time::Duration;

struct StreamWireState {
    rstd::async::CompletionQueue<Bytes> input;
    bool                                cancelled {};
    usize                               reads;
    explicit StreamWireState(rstd::async::CompletionQueue<Bytes> queue): input(rstd::move(queue)) {}
};
struct StreamWire {
    rstd::sync::Arc<StreamWireState> state;
    auto                             read() -> coro<Result<Bytes, empty>> {
        ++state->reads;
        auto result = co_await state->input.next();
        if (result.is_err() || result->is_none()) co_return Err(empty {});
        co_return Ok(result->take().unwrap());
    }
    auto write(Bytes bytes) -> coro<Result<usize, empty>> { co_return Ok(bytes.len()); }
    void cancel() {
        state->cancelled = true;
        state->input.close();
    }
};
using StreamConnection = WebSocketConnection<StreamWire>;

auto messages_roundtrip() -> coro<bool> {
    auto pair       = rstd::async::CompletionQueue<Bytes>::make().unwrap();
    auto wire       = rstd::sync::Arc<StreamWireState>::make(rstd::move(pair.get<0>()));
    auto connection = StreamConnection::start(StreamWire { wire.clone() }, Role::Server).unwrap();
    auto source     = connection.messages().unwrap();
    if (connection.messages().is_ok()) co_return false;
    auto busy = co_await connection.receive();
    if (busy.is_err() || busy->is_ok() || busy->unwrap_err() != WebSocketError::Busy)
        co_return false;
    auto timed = co_await rstd::async::timeout(rstd::stream::next(source), Duration {});
    if (timed.is_ok() || wire->cancelled) co_return false;
    auto frame =
        encode({ Kind::Text, Bytes::make() }, Role::Client, Some(Mask { 1, 2, 3, 4 })).unwrap();
    if (pair.get<1>().push(rstd::move(frame)).is_err()) co_return false;
    auto message =
        co_await rstd::async::timeout(rstd::stream::next(source), Duration::from_secs(u64(2)));
    if (message.is_err() || message->is_none() || (**message).is_err() ||
        ! (**message)->data.is_empty())
        co_return false;
    auto closing =
        encode({ Kind::Close, Bytes::make() }, Role::Client, Some(Mask { 1, 2, 3, 4 })).unwrap();
    if (pair.get<1>().push(rstd::move(closing)).is_err()) co_return false;
    auto end =
        co_await rstd::async::timeout(rstd::stream::next(source), Duration::from_secs(u64(2)));
    bool ok = end.is_ok() && end->is_none() && (co_await rstd::stream::next(source)).is_none();
    co_await connection.shutdown();
    co_return ok;
}
auto cancelled_messages(bool drop) -> coro<bool> {
    auto pair       = rstd::async::CompletionQueue<Bytes>::make().unwrap();
    auto wire       = rstd::sync::Arc<StreamWireState>::make(rstd::move(pair.get<0>()));
    auto connection = StreamConnection::start(StreamWire { wire.clone() }, Role::Server).unwrap();
    {
        auto source = connection.messages().unwrap();
        if ((co_await rstd::async::timeout(rstd::stream::next(source), Duration {})).is_ok())
            co_return false;
        if (! drop) {
            connection.cancel();
            auto error = co_await rstd::stream::next(source);
            if (error.is_none() || error->is_ok() ||
                error->unwrap_err() != WebSocketError::Cancelled)
                co_return false;
            if ((co_await rstd::stream::next(source)).is_some()) co_return false;
        }
    }
    bool ok = wire->cancelled;
    co_await connection.shutdown();
    co_return ok;
}
TEST(MessageStream, TimeoutRetainsReceiverEmptyMessageAndCloseEndsStream) {
    auto runtime = rstd::async::RuntimeBuilder::current_thread().enable_all().build().unwrap();
    EXPECT_TRUE(runtime.block_on(messages_roundtrip()));
}
TEST(MessageStream, TerminalErrorIsReportedOnceAndDropCancelsPendingReceive) {
    auto runtime = rstd::async::RuntimeBuilder::current_thread().enable_all().build().unwrap();
    EXPECT_TRUE(runtime.block_on(cancelled_messages(false)));
    EXPECT_TRUE(runtime.block_on(cancelled_messages(true)));
}

struct ShutdownWire : StreamWire {
    int* released;
    ShutdownWire(rstd::sync::Arc<StreamWireState> wire, int& count)
        : StreamWire { rstd::move(wire) }, released(&count) {}
    ShutdownWire(ShutdownWire&& other) noexcept
        : StreamWire(rstd::move(other)), released(rstd::exchange(other.released, nullptr)) {}
    ~ShutdownWire() {
        if (released) ++*released;
    }
};
auto shutdown_wait(bool started) -> coro<bool> {
    auto pair     = rstd::async::CompletionQueue<Bytes>::make().unwrap();
    auto wire     = rstd::sync::Arc<StreamWireState>::make(rstd::move(pair.get<0>()));
    int  released = 0;
    auto connection =
        WebSocketConnection<ShutdownWire>::start(ShutdownWire(wire.clone(), released), Role::Server)
            .unwrap();
    if (started) co_await rstd::async::yield_now();
    auto waiting = rstd::move(connection).into_shutdown();
    if (! wire->cancelled) co_return false;
    (void)co_await rstd::async::timeout(rstd::future::by_ref(waiting), Duration {});
    auto resumed = rstd::move(waiting);
    (void)co_await rstd::future::by_ref(resumed);
    if (released != 1) co_return false;
    (void)co_await rstd::future::by_ref(resumed);
    co_return released == 1;
}
TEST(WebSocketShutdown, OwnedWaitCanMoveAfterZeroDeadlineAndFinishTwice) {
    auto runtime = rstd::async::RuntimeBuilder::current_thread().enable_all().build().unwrap();
    EXPECT_TRUE(runtime.block_on(shutdown_wait(false)));
    EXPECT_TRUE(runtime.block_on(shutdown_wait(true)));
}
TEST(WebSocketShutdown, PreparedConnectionDoesNotRunBeforeLaunchAndCanRewaitShutdown) {
    auto runtime = rstd::async::RuntimeBuilder::current_thread().enable_all().build().unwrap();
    auto test    = [&]() -> coro<bool> {
        auto pair = rstd::async::CompletionQueue<Bytes>::make().unwrap();
        auto wire = rstd::sync::Arc<StreamWireState>::make(rstd::move(pair.get<0>()));
        auto connection =
            StreamConnection::prepare(StreamWire { wire.clone() }, Role::Server).unwrap();
        co_await rstd::async::yield_now();
        if (wire->reads != usize()) co_return false;
        if (connection.launch(runtime.handle()).is_err()) co_return false;
        if (connection.launch(runtime.handle()).unwrap_err() != WebSocketError::Busy)
            co_return false;
        co_await rstd::async::yield_now();
        if (wire->reads != usize(1)) co_return false;
        (void)co_await rstd::async::timeout(connection.shutdown().into_future(), Duration {});
        co_await connection.shutdown();
        co_await connection.shutdown();
        co_return wire->cancelled;
    };
    EXPECT_TRUE(runtime.block_on(test()));
}

struct ErrorWire {
    rstd::sync::Arc<StreamWireState> state;
    WebSocketError                   error;
    bool                             writing;
    auto                             read() -> coro<WebSocketResult<Bytes>> {
        if (! writing) co_return Err(error);
        auto result = co_await state->input.next();
        if (result.is_err() || result->is_none()) co_return Err(WebSocketError::Transport);
        co_return Ok(result->take().unwrap());
    }
    auto write(Bytes) -> coro<WebSocketResult<usize>> { co_return Err(error); }
    void cancel() {
        state->cancelled = true;
        state->input.close();
    }
};
auto transport_error(WebSocketError error, bool writing) -> coro<bool> {
    auto pair       = rstd::async::CompletionQueue<Bytes>::make().unwrap();
    auto wire       = rstd::sync::Arc<StreamWireState>::make(rstd::move(pair.get<0>()));
    auto connection = WebSocketConnection<ErrorWire>::start(
                          ErrorWire { wire.clone(), error, writing }, Role::Server)
                          .unwrap();
    bool matched    = false;
    if (writing) {
        auto result =
            co_await connection.send({ Kind::Text, Bytes::copy_from_slice("x"_str.as_bytes()) });
        matched = result.is_ok() && result->is_err() && result->unwrap_err() == error;
    } else {
        auto source = connection.messages().unwrap();
        auto result = co_await rstd::stream::next(source);
        matched     = result.is_some() && result->is_err() && result->unwrap_err() == error &&
                      (co_await rstd::stream::next(source)).is_none();
    }
    co_await connection.shutdown();
    co_return matched && wire->cancelled;
}
TEST(MessageStream, PreservesTypedReadAndWriteTransportErrors) {
    auto runtime = rstd::async::RuntimeBuilder::current_thread().enable_all().build().unwrap();
    for (auto error : array<WebSocketError, 3> {
             WebSocketError::Timeout, WebSocketError::Cancelled, WebSocketError::Transport }) {
        EXPECT_TRUE(runtime.block_on(transport_error(error, false)));
        EXPECT_TRUE(runtime.block_on(transport_error(error, true)));
    }
}
auto protocol_error() -> coro<bool> {
    auto pair       = rstd::async::CompletionQueue<Bytes>::make().unwrap();
    auto wire       = rstd::sync::Arc<StreamWireState>::make(rstd::move(pair.get<0>()));
    auto connection = StreamConnection::start(StreamWire { wire.clone() }, Role::Server).unwrap();
    auto source     = connection.messages().unwrap();
    auto frame =
        encode({ Kind::Text, Bytes::copy_from_slice("x"_str.as_bytes()) }, Role::Server).unwrap();
    pair.get<1>().push(rstd::move(frame)).unwrap();
    auto result  = co_await rstd::stream::next(source);
    bool matched = result.is_some() && result->is_err() &&
                   result->unwrap_err() == WebSocketError::Protocol &&
                   (co_await rstd::stream::next(source)).is_none();
    co_await connection.shutdown();
    co_return matched && wire->cancelled;
}
TEST(MessageStream, InvalidFrameReportsProtocolErrorOnceThenEndsStream) {
    auto runtime = rstd::async::RuntimeBuilder::current_thread().enable_all().build().unwrap();
    EXPECT_TRUE(runtime.block_on(protocol_error()));
}
