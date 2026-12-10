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
enum class ReceivePolicy
{
    Wait,
    Fail
};
struct WebSocketOptions {
    liwebsocketo::Limits limits;
    usize                receive_messages { 16 };
    usize                receive_bytes { 1048576 };
    ReceivePolicy        receive_policy { ReceivePolicy::Wait };
    // Retains the receive slot and budget until release_received().
    bool                 retain_received {};
    rstd::time::Duration close_timeout { rstd::time::Duration::from_secs(u64(5)) };
};
// Transport supports an overlapping read, write and cancellation.
template<class Transport>
class WebSocketConnection {
    struct TaskFields {
        Vec<rstd::async::JoinHandle<void>> tasks;
        usize                              joined;
        bool                               started {}, stopped {};
    };
    struct TaskState {
        rstd::sync::Mutex<TaskFields> fields { TaskFields {} };
        rstd::async::Mutex<empty>     gate { empty {} };
    };
    static void stop_tasks(const Arc<TaskState>& state) {
        auto f     = state->fields.lock().unwrap();
        f->stopped = true;
        for (usize i = f->joined; i < f->tasks.len(); ++i) f->tasks[i].abort();
    }
    static auto join_tasks(Arc<TaskState> state) -> coro<void> {
        auto gate = co_await state->gate.lock();
        for (;;) {
            auto task = [&]() -> rstd::async::JoinHandle<void>* {
                auto f = state->fields.lock().unwrap();
                if (f->joined == f->tasks.len()) {
                    f->tasks.clear();
                    f->joined = usize();
                    return nullptr;
                }
                return &f->tasks[f->joined];
            }();
            if (! task) co_return;
            (void)co_await rstd::future::by_ref(*task);
            ++state->fields.lock().unwrap()->joined;
        }
    }

public:
    class ShutdownWait {
        Arc<TaskState>                      state_;
        Option<typename coro<void>::Future> waiting_;
        bool                                done_ {};
        friend class WebSocketConnection;
        explicit ShutdownWait(Arc<TaskState> state): state_(rstd::move(state)) {}

    public:
        using Output = empty;
        void abort() { stop_tasks(state_); }
        auto poll(mut_ref<ShutdownWait> self, rstd::task::Context& cx) -> rstd::task::Poll<empty> {
            using Poll = rstd::task::Poll<empty>;
            if (self->done_) return Poll::Ready(empty {});
            self->abort();
            if (self->waiting_.is_none())
                self->waiting_ = Some(join_tasks(self->state_.clone()).into_future());
            if (rstd::future::poll(*self->waiting_, cx).is_pending()) return Poll::Pending();
            self->waiting_ = None();
            self->done_    = true;
            return Poll::Ready(empty {});
        }
    };

private:
    struct Send {
        liwebsocketo::Message                    message;
        CompletionHandle<WebSocketResult<empty>> completion;
    };
    struct Fields {
        liwebsocketo::Session                                    session;
        Option<WebSocketError>                                   terminal;
        Vec<liwebsocketo::Message, rstd::alloc::SharedAllocator> incoming;
        usize                  bytes {}, retained_bytes {}, retained_messages {};
        Option<LimitViolation> limit;
        Option<CompletionHandle<WebSocketResult<liwebsocketo::Message>>> receiving;
        bool                                                             message_stream {};
        Option<Send>                                                     sending;
        Option<CompletionHandle<WebSocketResult<empty>>>                 writing, closing;
        Fields(Role role, const WebSocketOptions& options, rstd::alloc::SharedAllocator allocator)
            : session(role, options.limits, options.close_timeout, allocator.clone()),
              incoming(rstd::move(allocator)) {}
    };
    struct State {
        mutable Transport         wire;
        WebSocketOptions          options;
        rstd::sync::Mutex<Fields> fields;
        rstd::async::Notify       wake, capacity;
        State(Transport                    connection,
              Role                         role,
              WebSocketOptions             limits,
              rstd::async::Notify          notify,
              rstd::async::Notify          receive_capacity,
              rstd::alloc::SharedAllocator allocator)
            : wire(rstd::move(connection)),
              options(limits),
              fields(role, limits, rstd::move(allocator)),
              wake(rstd::move(notify)),
              capacity(rstd::move(receive_capacity)) {}
        void stop(Fields& fields, WebSocketError error) const {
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
            if constexpr (requires { wire.finish(); }) {
                if (error != WebSocketError::Closed || wire.finish().is_err()) wire.cancel();
            } else
                wire.cancel();
            (void)wake.notifier().notify();
            (void)capacity.notifier().notify();
        }
    };
    Arc<State>     state_;
    Arc<TaskState> tasks_ { Arc<TaskState>::make() };
    Option<String> protocol_;
    explicit WebSocketConnection(Arc<State> state, Option<String> protocol)
        : state_(rstd::move(state)), protocol_(rstd::move(protocol)) {}
    template<class T>
    static auto rejected(WebSocketError error) -> Completion<WebSocketResult<T>> {
        auto pair = Completion<WebSocketResult<T>>::make().unwrap();
        (void)pair.template get<1>().complete(Err(error));
        return rstd::move(pair.template get<0>());
    }
    static auto receive_from(const Arc<State>& state, bool stream)
        -> Completion<WebSocketResult<liwebsocketo::Message>> {
        auto fields = state->fields.lock().unwrap();
        if (fields->receiving.is_some() || fields->retained_messages > usize() ||
            (! stream && fields->message_stream))
            return rejected<liwebsocketo::Message>(WebSocketError::Busy);
        if (fields->incoming.is_empty() && fields->terminal.is_some())
            return rejected<liwebsocketo::Message>(*fields->terminal);
        auto pair = Completion<WebSocketResult<liwebsocketo::Message>>::make().unwrap();
        if (! fields->incoming.is_empty()) {
            auto message = fields->incoming.remove(usize());
            if (state->options.retain_received) {
                fields->retained_bytes += message.data.len();
                ++fields->retained_messages;
            } else
                fields->bytes -= message.data.len();
            (void)pair.get<1>().complete(Ok(rstd::move(message)));
        } else
            fields->receiving = Some(rstd::move(pair.get<1>()));
        (void)state->capacity.notifier().notify();
        return rstd::move(pair.get<0>());
    }
    template<class E>
    static auto wire_error(const E& error) -> WebSocketError {
        if constexpr (rstd::mtp::same_as<E, WebSocketError>)
            return error;
        else
            return WebSocketError::Transport;
    }
    static auto wait_capacity(Arc<State> state, usize bytes, bool decoded) -> coro<bool> {
        for (;;) {
            {
                auto fields = state->fields.lock().unwrap();
                if (fields->terminal.is_some()) co_return false;
                if (fields->session.state() != SessionState::Open) co_return true;
                if (decoded && bytes > state->options.receive_bytes) {
                    fields->limit =
                        Some(LimitViolation { LimitKind::ReceiveBytes,
                                              u64(state->options.receive_bytes.to_primitive()),
                                              u64(bytes.to_primitive()) });
                    state->stop(*fields, WebSocketError::Overflow);
                    co_return false;
                }
                bool count = fields->incoming.len() + fields->retained_messages >=
                             state->options.receive_messages;
                bool full  = bytes > state->options.receive_bytes - fields->bytes;
                if (! count && ! full) co_return true;
                if (state->options.receive_policy == ReceivePolicy::Fail) {
                    fields->limit = Some(LimitViolation {
                        count ? LimitKind::ReceiveMessages : LimitKind::ReceiveBytes,
                        u64((count ? state->options.receive_messages : state->options.receive_bytes)
                                .to_primitive()),
                        u64((count ? fields->incoming.len() + fields->retained_messages + usize(1)
                                   : fields->bytes + bytes)
                                .to_primitive()) });
                    state->stop(*fields, WebSocketError::Overflow);
                    co_return false;
                }
            }
            if ((co_await state->capacity.notified()).is_err()) {
                auto fields = state->fields.lock().unwrap();
                state->stop(*fields, WebSocketError::Transport);
                co_return false;
            }
        }
    }
    static auto read_loop(Arc<State> state) -> coro<void> {
        for (;;) {
            if (state->options.receive_policy == ReceivePolicy::Wait &&
                ! co_await wait_capacity(state.clone(), usize(1), false))
                co_return;
            auto input = co_await state->wire.read();
            {
                auto fields = state->fields.lock().unwrap();
                if (fields->terminal.is_some()) co_return;
                if (input.is_err() || input->is_empty()) {
                    state->stop(*fields,
                                input.is_err() ? wire_error(input.unwrap_err())
                                               : WebSocketError::Transport);
                    co_return;
                }
            }
            auto bytes = rstd::move(input).unwrap();
            while (! bytes.is_empty()) {
                if (state->options.receive_policy == ReceivePolicy::Wait &&
                    ! co_await wait_capacity(state.clone(), usize(1), false))
                    co_return;
                Option<liwebsocketo::Message> message;
                {
                    auto fields = state->fields.lock().unwrap();
                    if (fields->terminal.is_some()) co_return;
                    auto next = fields->session.receive(bytes.as_slice());
                    if (next.is_err()) {
                        fields->limit = fields->session.limit_violation();
                        state->stop(*fields,
                                    next.unwrap_err() == SessionError::Timeout
                                        ? WebSocketError::Timeout
                                        : WebSocketError::Protocol);
                        co_return;
                    }
                    bytes.advance(next->consumed);
                    message = next->message.take();
                    (void)state->wake.notifier().notify();
                    if (fields->session.state() == SessionState::Closed) {
                        state->stop(*fields, WebSocketError::Closed);
                        co_return;
                    }
                    if (message.is_some() && message->kind == Kind::Close) co_return;
                }
                if (message.is_none()) continue;
                if (! co_await wait_capacity(state.clone(), message->data.len(), true)) co_return;
                auto fields = state->fields.lock().unwrap();
                if (fields->terminal.is_some()) co_return;
                if (fields->session.state() != SessionState::Open) continue;
                if (fields->receiving.is_some()) {
                    if (state->options.retain_received) {
                        fields->bytes += message->data.len();
                        fields->retained_bytes += message->data.len();
                        ++fields->retained_messages;
                    }
                    auto waiter = fields->receiving.take().unwrap();
                    if (waiter.complete(Ok(message.take().unwrap())).is_err()) {
                        state->stop(*fields, WebSocketError::Cancelled);
                        co_return;
                    }
                } else {
                    fields->bytes += message->data.len();
                    fields->incoming.push(message.take().unwrap());
                }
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
                auto size    = frame.bytes.len() < usize(65536) ? frame.bytes.len() : usize(65536);
                auto chunk   = frame.bytes.split_to(size);
                auto written = co_await state->wire.write(rstd::move(chunk));
                if (written.is_err() || *written != size) {
                    auto fields = state->fields.lock().unwrap();
                    state->stop(*fields,
                                written.is_err() ? wire_error(written.unwrap_err())
                                                 : WebSocketError::Transport);
                    co_return;
                }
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
    static auto prepare(Transport                    wire,
                        Role                         role,
                        WebSocketOptions             options   = {},
                        Option<String>               protocol  = {},
                        rstd::alloc::SharedAllocator allocator = {})
        -> WebSocketResult<WebSocketConnection> {
        if (options.receive_messages == usize() || options.receive_bytes == usize())
            return Err(WebSocketError::Protocol);
        auto wake = rstd::async::Notify::make();
        if (wake.is_err()) return Err(WebSocketError::Transport);
        auto capacity = rstd::async::Notify::make();
        if (capacity.is_err()) return Err(WebSocketError::Transport);
        auto state = Arc<State>::make(rstd::move(wire),
                                      role,
                                      options,
                                      rstd::move(wake).unwrap(),
                                      rstd::move(capacity).unwrap(),
                                      rstd::move(allocator));
        return Ok(WebSocketConnection(rstd::move(state), rstd::move(protocol)));
    }
    auto launch(rstd::async::RuntimeHandle runtime) const -> WebSocketResult<empty> {
        if (state_->fields.lock().unwrap()->terminal.is_some()) return Err(WebSocketError::Closed);
        auto f = tasks_->fields.lock().unwrap();
        if (f->stopped) return Err(WebSocketError::Closed);
        if (f->started) return Err(WebSocketError::Busy);
        f->started = true;
        f->tasks.push(runtime.spawn(read_loop(state_.clone())));
        f->tasks.push(runtime.spawn(write_loop(state_.clone())));
        f->tasks.push(runtime.spawn(timer_loop(state_.clone())));
        return Ok(empty {});
    }
    static auto start(Transport                    wire,
                      Role                         role,
                      WebSocketOptions             options   = {},
                      Option<String>               protocol  = {},
                      rstd::alloc::SharedAllocator allocator = {})
        -> WebSocketResult<WebSocketConnection> {
        auto prepared =
            prepare(rstd::move(wire), role, options, rstd::move(protocol), rstd::move(allocator));
        if (prepared.is_err()) return prepared;
        auto connection = rstd::move(prepared).unwrap();
        auto f          = connection.tasks_->fields.lock().unwrap();
        f->started      = true;
        f->tasks.push(rstd::async::spawn(read_loop(connection.state_.clone())));
        f->tasks.push(rstd::async::spawn(write_loop(connection.state_.clone())));
        f->tasks.push(rstd::async::spawn(timer_loop(connection.state_.clone())));
        return Ok(rstd::move(connection));
    }
    auto protocol() const -> const Option<String>& { return protocol_; }
    auto terminal() const -> Option<WebSocketError> {
        return state_->fields.lock().unwrap()->terminal;
    }
    auto protocol_error() const -> Option<MessageError> {
        return state_->fields.lock().unwrap()->session.protocol_error();
    }
    auto limit_violation() const -> Option<LimitViolation> {
        return state_->fields.lock().unwrap()->limit;
    }
    auto has_messages() const -> bool {
        auto f = state_->fields.lock().unwrap();
        return ! f->incoming.is_empty() || f->retained_messages > usize();
    }
    void discard_received() const {
        auto f = state_->fields.lock().unwrap();
        f->incoming.clear();
        f->bytes = f->retained_bytes;
        (void)state_->capacity.notifier().notify();
    }
    void release_received() const {
        auto f = state_->fields.lock().unwrap();
        if (f->retained_messages == usize()) return;
        f->bytes          = f->bytes >= f->retained_bytes ? f->bytes - f->retained_bytes : usize();
        f->retained_bytes = {};
        f->retained_messages = {};
        (void)state_->capacity.notifier().notify();
    }
    auto send(liwebsocketo::Message message) const -> Completion<WebSocketResult<empty>> {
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
    auto receive() const -> Completion<WebSocketResult<liwebsocketo::Message>> {
        return receive_from(state_, false);
    }
    auto has_receiver() const -> bool {
        auto fields = state_->fields.lock().unwrap();
        return fields->receiving.is_some() || fields->message_stream;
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
    auto close(Bytes payload = {}) const -> Completion<WebSocketResult<empty>> {
        auto fields = state_->fields.lock().unwrap();
        if (fields->terminal.is_some()) return rejected<empty>(*fields->terminal);
        if (fields->closing.is_some()) return rejected<empty>(WebSocketError::Busy);
        if (fields->session.close(rstd::move(payload)).is_err())
            return rejected<empty>(WebSocketError::Protocol);
        if (fields->sending.is_some())
            (void)fields->sending.take()->completion.complete(Err(WebSocketError::Closed));
        auto pair       = Completion<WebSocketResult<empty>>::make().unwrap();
        fields->closing = Some(rstd::move(pair.get<1>()));
        (void)state_->capacity.notifier().notify();
        (void)state_->wake.notifier().notify();
        return rstd::move(pair.get<0>());
    }
    void cancel() const {
        if (! state_) return;
        auto fields = state_->fields.lock().unwrap();
        state_->stop(*fields, WebSocketError::Cancelled);
    }
    auto shutdown() const -> coro<void> {
        cancel();
        stop_tasks(tasks_);
        return join_tasks(tasks_.clone());
    }
    auto into_shutdown() && -> ShutdownWait {
        cancel();
        stop_tasks(tasks_);
        state_.reset();
        return ShutdownWait(tasks_.clone());
    }
};
} // namespace liwebsocketo
