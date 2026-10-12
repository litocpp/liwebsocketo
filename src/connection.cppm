export module liwebsocketo:connection;
export import :session;

using namespace rstd::prelude;
using rstd::async::Completion;
using rstd::async::CompletionHandle;
using rstd::async::coro;
using rstd::bytes::Bytes;
using rstd::sync::Arc;

export namespace liwebsocketo
{
enum class WebSocketError
{
    Busy,
    Closed,
    Cancelled,
    Transport,
    Protocol,
    Timeout,
    Overflow,
    Random
};
template<class T>
using WebSocketResult = rstd::Result<T, WebSocketError>;
struct WebSocketOptions {
    liwebsocketo::Limits limits;
    usize                receive_messages { 16 };
    usize                receive_bytes { 1048576 };
    rstd::time::Duration close_timeout { rstd::time::Duration::from_secs(u64(5)) };
};
// Transport provides cancellable read/write coroutines and cancel().
template<class Transport>
class WebSocketConnection {
public:
    class ShutdownWait {
        using Task = rstd::async::AbortOnDropHandle<void>;
        Vec<Task>                          tasks_;
        Option<rstd::async::JoinAll<Task>> joined_;

    public:
        using Output = empty;
        ShutdownWait(rstd::async::JoinHandle<void> reader,
                     rstd::async::JoinHandle<void> writer,
                     rstd::async::JoinHandle<void> timer)
            : tasks_(Vec<Task>::with_capacity(usize(3))) {
            tasks_.push(Task(rstd::move(reader)));
            tasks_.push(Task(rstd::move(writer)));
            tasks_.push(Task(rstd::move(timer)));
        }
        void abort() {
            if (tasks_.is_empty()) return;
            for (auto& task : tasks_) task.abort();
            joined_ = Some(rstd::async::join_all(rstd::move(tasks_)));
        }
        auto poll(mut_ref<ShutdownWait> self, rstd::task::Context& cx) -> rstd::task::Poll<empty> {
            self->abort();
            if (self->joined_.is_some()) {
                if (rstd::future::poll(*self->joined_, cx).is_pending())
                    return rstd::task::Poll<empty>::Pending();
                self->joined_ = None();
            }
            return rstd::task::Poll<empty>::Ready(empty {});
        }
    };

private:
    struct Send {
        liwebsocketo::Message                    message;
        CompletionHandle<WebSocketResult<empty>> completion;
    };
    struct Fields {
        liwebsocketo::Session                                            session;
        Option<WebSocketError>                                           terminal;
        Vec<liwebsocketo::Message>                                       incoming;
        usize                                                            bytes {};
        Option<CompletionHandle<WebSocketResult<liwebsocketo::Message>>> receiving;
        bool                                                             message_stream {};
        Option<Send>                                                     sending;
        Option<CompletionHandle<WebSocketResult<empty>>>                 writing, closing;
        Fields(Role role, const WebSocketOptions& options)
            : session(role, options.limits, options.close_timeout) {}
    };
    struct State {
        Transport                 wire;
        WebSocketOptions          options;
        rstd::sync::Mutex<Fields> fields;
        rstd::async::Notify       wake;
        State(Transport connection, Role role, WebSocketOptions limits, rstd::async::Notify notify)
            : wire(rstd::move(connection)),
              options(limits),
              fields(role, limits),
              wake(rstd::move(notify)) {}
        void stop(Fields& fields, WebSocketError error) {
            if (fields.terminal.is_some()) return;
            fields.terminal = Some(error);
            fields.session.fail();
            if (fields.receiving.is_some()) (void)fields.receiving.take()->complete(Err(error));
            if (fields.sending.is_some())
                (void)fields.sending.take()->completion.complete(Err(error));
            if (fields.writing.is_some()) (void)fields.writing.take()->complete(Err(error));
            if (fields.closing.is_some()) {
                auto done = fields.closing.take().unwrap();
                if (error == WebSocketError::Closed)
                    (void)done.complete(Ok(empty {}));
                else
                    (void)done.complete(Err(error));
            }
            if (error != WebSocketError::Closed) {
                fields.incoming.clear();
                fields.bytes = {};
            }
            wire.cancel();
            (void)wake.notifier().notify();
        }
    };
    Arc<State>     state_;
    ShutdownWait   tasks_;
    Option<String> protocol_;
    explicit WebSocketConnection(Arc<State> state, Option<String> protocol)
        : state_(rstd::move(state)),
          tasks_(rstd::async::spawn(read_loop(state_.clone())),
                 rstd::async::spawn(write_loop(state_.clone())),
                 rstd::async::spawn(timer_loop(state_.clone()))),
          protocol_(rstd::move(protocol)) {}
    template<class T>
    static auto rejected(WebSocketError error) -> Completion<WebSocketResult<T>> {
        auto pair = Completion<WebSocketResult<T>>::make().unwrap();
        (void)pair.template get<1>().complete(Err(error));
        return rstd::move(pair.template get<0>());
    }
    static auto receive_from(const Arc<State>& state, bool stream)
        -> Completion<WebSocketResult<liwebsocketo::Message>> {
        auto fields = state->fields.lock().unwrap();
        if (fields->receiving.is_some() || (! stream && fields->message_stream))
            return rejected<liwebsocketo::Message>(WebSocketError::Busy);
        if (fields->incoming.is_empty() && fields->terminal.is_some())
            return rejected<liwebsocketo::Message>(*fields->terminal);
        auto pair = Completion<WebSocketResult<liwebsocketo::Message>>::make().unwrap();
        if (! fields->incoming.is_empty()) {
            auto message = fields->incoming.remove(usize());
            fields->bytes -= message.data.len();
            (void)pair.get<1>().complete(Ok(rstd::move(message)));
        } else
            fields->receiving = Some(rstd::move(pair.get<1>()));
        return rstd::move(pair.get<0>());
    }
    template<class E>
    static auto wire_error(const E& error) -> WebSocketError {
        if constexpr (rstd::mtp::same_as<E, WebSocketError>)
            return error;
        else
            return WebSocketError::Transport;
    }
    static auto read_loop(Arc<State> state) -> coro<void> {
        for (;;) {
            auto input  = co_await state->wire.read();
            auto fields = state->fields.lock().unwrap();
            if (fields->terminal.is_some()) co_return;
            if (input.is_err() || input->is_empty()) {
                state->stop(*fields,
                            input.is_err() ? wire_error(input.unwrap_err())
                                           : WebSocketError::Transport);
                co_return;
            }
            auto bytes = rstd::move(input).unwrap();
            while (! bytes.is_empty()) {
                auto next = fields->session.receive(bytes.as_slice());
                if (next.is_err()) {
                    state->stop(*fields,
                                next.unwrap_err() == liwebsocketo::SessionError::Timeout
                                    ? WebSocketError::Timeout
                                    : WebSocketError::Protocol);
                    co_return;
                }
                bytes.advance(next->consumed);
                bool peer_close =
                    next->message.is_some() && next->message->kind == liwebsocketo::Kind::Close;
                if (next->message.is_some() && ! peer_close) {
                    auto message = next->message.take().unwrap();
                    if (fields->receiving.is_some()) {
                        auto waiter = fields->receiving.take().unwrap();
                        if (waiter.is_closed()) {
                            state->stop(*fields, WebSocketError::Cancelled);
                            co_return;
                        }
                        if (waiter.complete(Ok(rstd::move(message))).is_err()) {
                            state->stop(*fields, WebSocketError::Cancelled);
                            co_return;
                        }
                    } else {
                        if (fields->incoming.len() >= state->options.receive_messages ||
                            message.data.len() > state->options.receive_bytes - fields->bytes) {
                            state->stop(*fields, WebSocketError::Overflow);
                            co_return;
                        }
                        fields->bytes += message.data.len();
                        fields->incoming.push(rstd::move(message));
                    }
                }
                (void)state->wake.notifier().notify();
                if (fields->session.state() == liwebsocketo::SessionState::Closed) {
                    state->stop(*fields, WebSocketError::Closed);
                    co_return;
                }
                if (peer_close) co_return;
            }
        }
    }
    static auto write_loop(Arc<State> state) -> coro<void> {
        for (;;) {
            Option<liwebsocketo::Outbound> output;
            {
                auto fields = state->fields.lock().unwrap();
                if (fields->terminal.is_some()) co_return;
                auto control = fields->session.next_control();
                if (control.is_err()) {
                    state->stop(*fields,
                                control.unwrap_err() == liwebsocketo::SessionError::Timeout
                                    ? WebSocketError::Timeout
                                    : WebSocketError::Protocol);
                    co_return;
                }
                output = rstd::move(control).unwrap();
                if (output.is_none() && fields->sending.is_some()) {
                    auto send = fields->sending.take().unwrap();
                    if (send.completion.is_closed()) {
                        state->stop(*fields, WebSocketError::Cancelled);
                        co_return;
                    }
                    auto prepared = fields->session.send(send.message);
                    if (prepared.is_err()) {
                        (void)send.completion.complete(Err(WebSocketError::Protocol));
                        if (fields->session.state() == liwebsocketo::SessionState::Failed) {
                            state->stop(*fields, WebSocketError::Random);
                            co_return;
                        }
                        continue;
                    }
                    output          = Some(rstd::move(prepared).unwrap());
                    fields->writing = Some(rstd::move(send.completion));
                }
            }
            if (output.is_none()) {
                auto notified = co_await state->wake.notified();
                if (notified.is_err()) {
                    auto fields = state->fields.lock().unwrap();
                    state->stop(*fields, WebSocketError::Transport);
                    co_return;
                }
                continue;
            }
            auto frame = output.take().unwrap();
            while (! frame.bytes.is_empty()) {
                auto size = frame.bytes.len() < usize(65536) ? frame.bytes.len() : usize(65536);
                auto chunk =
                    Bytes::copy_from_slice(slice<u8>::from_raw_parts(frame.bytes.data(), size));
                auto written = co_await state->wire.write(rstd::move(chunk));
                if (written.is_err() || *written != size) {
                    auto fields = state->fields.lock().unwrap();
                    state->stop(*fields,
                                written.is_err() ? wire_error(written.unwrap_err())
                                                 : WebSocketError::Transport);
                    co_return;
                }
                frame.bytes.advance(size);
            }
            auto fields = state->fields.lock().unwrap();
            if (fields->terminal.is_some()) co_return;
            auto done = fields->session.written(frame.ticket);
            if (done.is_err()) {
                state->stop(*fields,
                            done.unwrap_err() == liwebsocketo::SessionError::Timeout
                                ? WebSocketError::Timeout
                                : WebSocketError::Protocol);
                co_return;
            }
            if (fields->writing.is_some()) (void)fields->writing.take()->complete(Ok(empty {}));
            if (fields->session.state() == liwebsocketo::SessionState::Closed) {
                state->stop(*fields, WebSocketError::Closed);
                co_return;
            }
        }
    }
    static auto timer_loop(Arc<State> state) -> coro<void> {
        for (;;) {
            co_await rstd::async::sleep(rstd::time::Duration::from_millis(u64(10)));
            auto fields = state->fields.lock().unwrap();
            if (fields->terminal.is_some()) co_return;
            if ((fields->receiving.is_some() && fields->receiving->is_closed()) ||
                (fields->sending.is_some() && fields->sending->completion.is_closed()) ||
                (fields->writing.is_some() && fields->writing->is_closed()) ||
                (fields->closing.is_some() && fields->closing->is_closed())) {
                state->stop(*fields, WebSocketError::Cancelled);
                co_return;
            }
            if (fields->session.check_timeout().is_err()) {
                state->stop(*fields, WebSocketError::Timeout);
                co_return;
            }
        }
    }

public:
    WebSocketConnection(const WebSocketConnection&)                    = delete;
    auto operator=(const WebSocketConnection&) -> WebSocketConnection& = delete;
    WebSocketConnection(WebSocketConnection&&) noexcept                = default;
    ~WebSocketConnection() { cancel(); }
    static auto
    start(Transport wire, Role role, WebSocketOptions options = {}, Option<String> protocol = {})
        -> WebSocketResult<WebSocketConnection> {
        if (options.receive_messages == usize() || options.receive_bytes == usize())
            return Err(WebSocketError::Protocol);
        auto wake = rstd::async::Notify::make();
        if (wake.is_err()) return Err(WebSocketError::Transport);
        auto state = Arc<State>::make(rstd::move(wire), role, options, rstd::move(wake).unwrap());
        return Ok(WebSocketConnection(rstd::move(state), rstd::move(protocol)));
    }
    auto protocol() const -> const Option<String>& { return protocol_; }
    auto send(liwebsocketo::Message message) -> Completion<WebSocketResult<empty>> {
        auto fields = state_->fields.lock().unwrap();
        if (fields->terminal.is_some()) return rejected<empty>(*fields->terminal);
        if (fields->session.state() != liwebsocketo::SessionState::Open)
            return rejected<empty>(WebSocketError::Closed);
        if (fields->sending.is_some() || fields->writing.is_some())
            return rejected<empty>(WebSocketError::Busy);
        if (message.data.len() > state_->options.limits.frame_bytes ||
            message.data.len() > state_->options.limits.message_bytes)
            return rejected<empty>(WebSocketError::Overflow);
        auto pair       = Completion<WebSocketResult<empty>>::make().unwrap();
        fields->sending = Some(Send { rstd::move(message), rstd::move(pair.get<1>()) });
        (void)state_->wake.notifier().notify();
        return rstd::move(pair.get<0>());
    }
    auto receive() -> Completion<WebSocketResult<liwebsocketo::Message>> {
        return receive_from(state_, false);
    }
    class MessageStream {
        friend class WebSocketConnection;
        Arc<State>                                                 state_;
        Option<Completion<WebSocketResult<liwebsocketo::Message>>> pending_;
        bool                                                       done_ {};
        bool                                                       owned_ { true };
        explicit MessageStream(Arc<State> state): state_(rstd::move(state)) {}
        void release() {
            if (! owned_) return;
            owned_                 = false;
            bool pending           = pending_.is_some();
            pending_               = None();
            auto fields            = state_->fields.lock().unwrap();
            fields->message_stream = false;
            if (pending) state_->stop(*fields, WebSocketError::Cancelled);
        }

    public:
        using Item                          = WebSocketResult<liwebsocketo::Message>;
        MessageStream(const MessageStream&) = delete;
        auto operator=(const MessageStream&) -> MessageStream& = delete;
        MessageStream(MessageStream&& other) noexcept
            : state_(rstd::move(other.state_)),
              pending_(other.pending_.take()),
              done_(other.done_),
              owned_(rstd::exchange(other.owned_, false)) {}
        auto operator=(MessageStream&& other) noexcept -> MessageStream& {
            if (this != &other) {
                release();
                state_   = rstd::move(other.state_);
                pending_ = other.pending_.take();
                done_    = other.done_;
                owned_   = rstd::exchange(other.owned_, false);
            }
            return *this;
        }
        ~MessageStream() { release(); }
        auto poll_next(mut_ref<MessageStream> self, rstd::task::Context& cx)
            -> rstd::task::Poll<Option<Item>> {
            using Poll = rstd::task::Poll<Option<Item>>;
            if (! self->owned_) rstd::panic { "MessageStream polled after move" };
            if (self->done_) return Poll::Ready(None());
            if (self->pending_.is_none()) self->pending_.insert(receive_from(self->state_, true));
            auto out = rstd::future::poll(*self->pending_, cx);
            if (out.is_pending()) return Poll::Pending();
            auto received  = rstd::move(out).take();
            self->pending_ = None();
            if (received.is_err()) {
                self->done_ = true;
                auto error  = rstd::move(received).unwrap_err();
                return Poll::Ready(Some(Item(Err(
                    error.is_canceled() ? WebSocketError::Cancelled : WebSocketError::Transport))));
            }
            auto item = rstd::move(received).unwrap();
            if (item.is_err()) {
                self->done_ = true;
                if (item.unwrap_err() == WebSocketError::Closed) return Poll::Ready(None());
            }
            return Poll::Ready(Some(rstd::move(item)));
        }
    };
    auto messages() -> WebSocketResult<MessageStream> {
        auto fields = state_->fields.lock().unwrap();
        if (fields->message_stream || fields->receiving.is_some()) return Err(WebSocketError::Busy);
        fields->message_stream = true;
        return Ok(MessageStream(state_.clone()));
    }
    auto close(Bytes payload = {}) -> Completion<WebSocketResult<empty>> {
        auto fields = state_->fields.lock().unwrap();
        if (fields->terminal.is_some()) return rejected<empty>(*fields->terminal);
        if (fields->closing.is_some()) return rejected<empty>(WebSocketError::Busy);
        if (fields->session.close(rstd::move(payload)).is_err())
            return rejected<empty>(WebSocketError::Protocol);
        if (fields->sending.is_some())
            (void)fields->sending.take()->completion.complete(Err(WebSocketError::Closed));
        auto pair       = Completion<WebSocketResult<empty>>::make().unwrap();
        fields->closing = Some(rstd::move(pair.get<1>()));
        (void)state_->wake.notifier().notify();
        return rstd::move(pair.get<0>());
    }
    void cancel() {
        if (! state_) return;
        auto fields = state_->fields.lock().unwrap();
        state_->stop(*fields, WebSocketError::Cancelled);
    }
    // Await once before destroying a connection when task reclamation must be complete.
    auto shutdown() -> coro<void> {
        cancel();
        tasks_.abort();
        (void)co_await rstd::future::by_ref(tasks_);
    }
    auto into_shutdown() && -> ShutdownWait {
        cancel();
        tasks_.abort();
        state_.reset();
        return rstd::move(tasks_);
    }
};
} // namespace liwebsocketo
