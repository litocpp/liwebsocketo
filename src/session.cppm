export module liwebsocketo:session;
export import :message;
using namespace rstd::prelude;

export namespace liwebsocketo
{
enum class SessionState
{
    Open,
    Closing,
    Closed,
    Failed
};
enum class SessionError
{
    Busy,
    Closed,
    Protocol,
    Random,
    Timeout,
    Transport,
    StaleWrite
};
struct Outbound {
    u64                ticket;
    rstd::bytes::Bytes bytes;
};

// Single-owner protocol state; the transport retains Outbound until write
// completion.
class Session {
    Role                         role_;
    Limits                       limits_;
    rstd::alloc::SharedAllocator allocator_;
    Decoder                      decoder_;
    SessionState                 state_ { SessionState::Open };
    Option<MessageError>         protocol_error_;
    Option<Message>              pong_, close_;
    Option<Kind>                 writing_;
    u64                          ticket_ {};
    bool                         close_sent_ {}, close_received_ {};
    Option<rstd::time::Instant>  closing_since_;
    rstd::time::Duration         close_timeout_;

    void closing() {
        state_ = SessionState::Closing;
        if (closing_since_.is_none()) closing_since_ = Some(rstd::time::Instant::now());
    }
    auto start(const Message& message) -> Result<Outbound, SessionError> {
        if (writing_.is_some()) return Err(SessionError::Busy);
        Option<Mask> mask;
        if (role_ == Role::Client) {
            Mask key {};
            if (rstd::random::fill_secure(key.as_mut_slice()).is_err()) {
                fail();
                return Err(SessionError::Random);
            }
            mask = Some(key);
        }
        auto bytes = encode(message, role_, mask, limits_, allocator_.clone());
        if (bytes.is_err()) return Err(SessionError::Protocol);
        if (ticket_ == u64::MAX) {
            fail();
            return Err(SessionError::Closed);
        }
        writing_ = Some(Kind(message.kind));
        return Ok(Outbound { ++ticket_, rstd::move(bytes).unwrap() });
    }

public:
    explicit Session(Role                 role,
                     Limits               limits        = {},
                     rstd::time::Duration close_timeout = rstd::time::Duration::from_secs(u64(5)),
                     rstd::alloc::SharedAllocator allocator = {})
        : role_(role),
          limits_(limits),
          allocator_(rstd::move(allocator)),
          decoder_(role, limits, allocator_.clone()),
          close_timeout_(close_timeout) {}
    Session(const Session&)                    = delete;
    auto operator=(const Session&) -> Session& = delete;
    auto state() const -> SessionState { return state_; }
    auto limit_violation() const -> Option<LimitViolation> { return decoder_.limit_violation(); }
    auto protocol_error() const -> Option<MessageError> { return protocol_error_; }
    void fail() {
        state_   = SessionState::Failed;
        pong_    = None();
        close_   = None();
        writing_ = None();
    }
    auto check_timeout() -> Result<empty, SessionError> {
        if (state_ == SessionState::Closing && closing_since_->elapsed() >= close_timeout_) {
            fail();
            return Err(SessionError::Timeout);
        }
        return Ok(empty {});
    }
    auto receive(slice<u8> bytes) -> Result<Progress, SessionError> {
        if (state_ == SessionState::Closed || state_ == SessionState::Failed || close_received_)
            return Err(SessionError::Closed);
        if (check_timeout().is_err()) return Err(SessionError::Timeout);
        auto decoded = decoder_.feed(bytes);
        if (decoded.is_err()) {
            protocol_error_ = Some(decoded.unwrap_err());
            fail();
            return Err(SessionError::Protocol);
        }
        auto progress = rstd::move(decoded).unwrap();
        if (progress.message.is_none()) return Ok(rstd::move(progress));
        auto& message = *progress.message;
        if (message.kind == Kind::Ping) {
            // Only the latest unanswered Ping needs a Pong; this slot is bounded to
            // 125 bytes.
            pong_            = Some(Message { Kind::Pong, rstd::move(message.data) });
            progress.message = None();
        } else if (message.kind == Kind::Close) {
            close_received_ = true;
            closing();
            pong_ = None();
            if (close_sent_)
                state_ = SessionState::Closed;
            else if (writing_.is_none() || *writing_ != Kind::Close)
                close_ = Some(Message { Kind::Close, message.data.clone() });
        } else if (state_ == SessionState::Closing && message.kind != Kind::Pong) {
            progress.message = None();
        }
        return Ok(rstd::move(progress));
    }
    auto send(const Message& message) -> Result<Outbound, SessionError> {
        if (state_ != SessionState::Open) return Err(SessionError::Closed);
        if (message.kind == Kind::Close || message.kind == Kind::Pong)
            return Err(SessionError::Protocol);
        if (pong_.is_some()) return Err(SessionError::Busy);
        return start(message);
    }
    auto close(rstd::bytes::Bytes payload = {}) -> Result<empty, SessionError> {
        if (state_ == SessionState::Closed || state_ == SessionState::Failed)
            return Err(SessionError::Closed);
        if (state_ == SessionState::Closing) return Ok(empty {});
        if (payload.len() > usize(125) || payload.len() > limits_.frame_bytes ||
            ! valid_close(payload.as_slice()))
            return Err(SessionError::Protocol);
        close_ = Some(Message { Kind::Close, rstd::move(payload) });
        closing();
        return Ok(empty {});
    }
    auto next_control() -> Result<Option<Outbound>, SessionError> {
        if (state_ == SessionState::Closed || state_ == SessionState::Failed)
            return Err(SessionError::Closed);
        if (check_timeout().is_err()) return Err(SessionError::Timeout);
        if (writing_.is_some()) return Err(SessionError::Busy);
        auto& pending = close_.is_some() ? close_ : pong_;
        if (pending.is_none()) return Ok(None<Outbound>());
        auto output = start(*pending);
        if (output.is_err()) return Err(output.unwrap_err());
        pending = None();
        return Ok(Some(rstd::move(output).unwrap()));
    }
    // A ticket completes only after the transport writes the entire frame.
    auto written(u64 ticket) -> Result<empty, SessionError> {
        if (state_ == SessionState::Failed || state_ == SessionState::Closed)
            return Err(SessionError::Closed);
        if (writing_.is_none() || ticket != ticket_) return Err(SessionError::StaleWrite);
        if (check_timeout().is_err()) return Err(SessionError::Timeout);
        auto kind = writing_.take().unwrap();
        if (kind == Kind::Close) {
            close_sent_ = true;
            if (close_received_) state_ = SessionState::Closed;
        }
        return Ok(empty {});
    }
    auto eof() -> Result<empty, SessionError> {
        if (state_ == SessionState::Closed) return Ok(empty {});
        fail();
        return Err(SessionError::Transport);
    }
};
} // namespace liwebsocketo
