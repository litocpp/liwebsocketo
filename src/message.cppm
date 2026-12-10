export module liwebsocketo:message;
export import rstd;
using namespace rstd::prelude;

export namespace liwebsocketo
{
enum class Role
{
    Client,
    Server
};
enum class Kind
{
    Text,
    Binary,
    Ping,
    Pong,
    Close
};
enum class MessageError
{
    Header,
    Mask,
    Length,
    TooLarge,
    Fragment,
    Utf8,
    Close,
    Closed,
    Truncated
};
struct Limits {
    usize frame_bytes { 65536 };
    usize message_bytes { 1048576 };
};
enum class LimitKind
{
    Frame,
    Message,
    ReceiveMessages,
    ReceiveBytes
};
struct LimitViolation {
    LimitKind kind;
    u64       maximum, observed;
};
struct Message {
    Kind               kind;
    rstd::bytes::Bytes data;
};
struct Progress {
    usize           consumed;
    Option<Message> message;
};
using Mask = array<u8, 4>;

auto valid_close(slice<u8> bytes) -> bool {
    if (bytes.is_empty()) return true;
    if (bytes.len() == usize(1)) return false;
    auto code = (unsigned(bytes[usize()].to_primitive()) << 8) | bytes[usize(1)].to_primitive();
    if (! ((code >= 1000 && code <= 1014 && code != 1004 && code != 1005 && code != 1006) ||
           (code >= 3000 && code <= 4999)))
        return false;
    return rstd::str_::from_utf8(bytes.subslice(usize(2), bytes.len() - usize(2))).is_ok();
}

class Decoder {
    Role                                  role_;
    Limits                                limits_;
    array<rstd::uint8_t, 14>              header_ {};
    unsigned                              have_ {}, need_ { 2 }, opcode_ {};
    bool                                  fin_ {}, masked_ {}, payload_ {}, closed_ {};
    rstd::uint64_t                        length_ {}, read_ {};
    unsigned                              mask_at_ {};
    Option<Kind>                          fragmented_;
    Option<MessageError>                  failure_;
    Option<LimitViolation>                limit_;
    Vec<u8, rstd::alloc::SharedAllocator> data_, control_;

    auto fail(MessageError error) -> Result<Progress, MessageError> {
        failure_ = Some(error);
        data_.clear();
        control_.clear();
        return Err(error);
    }
    auto start() -> Option<MessageError> {
        fin_    = (header_[usize(0)] & 128) != 0;
        opcode_ = header_[usize(0)] & 15;
        masked_ = (header_[usize(1)] & 128) != 0;
        if ((header_[usize(0)] & 112) != 0 || ! (opcode_ == 0 || opcode_ == 1 || opcode_ == 2 ||
                                                 opcode_ == 8 || opcode_ == 9 || opcode_ == 10))
            return Some(MessageError::Header);
        if (masked_ != (role_ == Role::Server)) return Some(MessageError::Mask);
        unsigned code = header_[usize(1)] & 127, extra = code == 126 ? 2 : code == 127 ? 8 : 0;
        length_ = extra ? 0 : code;
        for (unsigned i = 0; i < extra; ++i) length_ = (length_ << 8) | header_[usize(2 + i)];
        if ((code == 126 && length_ < 126) ||
            (code == 127 && (length_ < 65536 || (header_[usize(2)] & 128))))
            return Some(MessageError::Length);
        if (opcode_ >= 8 && (! fin_ || length_ > 125)) return Some(MessageError::Header);
        if (length_ > limits_.frame_bytes.to_primitive()) {
            limit_ = Some(LimitViolation {
                LimitKind::Frame, u64(limits_.frame_bytes.to_primitive()), u64(length_) });
            return Some(MessageError::TooLarge);
        }
        if (opcode_ < 8) {
            if ((opcode_ == 0) != fragmented_.is_some()) return Some(MessageError::Fragment);
            if (length_ > limits_.message_bytes.to_primitive() ||
                data_.len().to_primitive() > limits_.message_bytes.to_primitive() - length_) {
                limit_ = Some(LimitViolation { LimitKind::Message,
                                               u64(limits_.message_bytes.to_primitive()),
                                               u64(data_.len().to_primitive()) + u64(length_) });
                return Some(MessageError::TooLarge);
            }
            if (opcode_ != 0) fragmented_ = Some(opcode_ == 1 ? Kind::Text : Kind::Binary);
        }
        mask_at_ = 2 + extra;
        read_    = 0;
        payload_ = true;
        return None();
    }

public:
    explicit Decoder(Role role, Limits limits = {}, rstd::alloc::SharedAllocator allocator = {})
        : role_(role), limits_(limits), data_(allocator.clone()), control_(rstd::move(allocator)) {}
    auto limit_violation() const -> Option<LimitViolation> { return limit_; }
    auto feed(slice<u8> input) -> Result<Progress, MessageError> {
        if (failure_.is_some()) return Err(*failure_);
        if (closed_) return Err(MessageError::Closed);
        usize used;
        for (;;) {
            if (! payload_) {
                while (have_ < need_ && used < input.len()) {
                    header_[usize(have_++)] = input[used++].to_primitive();
                    if (have_ == 2) {
                        unsigned code = header_[usize(1)] & 127;
                        need_         = 2 +
                                        (code == 126   ? 2
                                         : code == 127 ? 8
                                                       : 0) +
                                        ((header_[usize(1)] & 128) ? 4 : 0);
                    }
                }
                if (have_ < need_) return Ok(Progress { used, None() });
                auto error = start();
                if (error.is_some()) return fail(*error);
            }
            auto& destination = opcode_ >= 8 ? control_ : data_;
            while (read_ < length_ && used < input.len()) {
                auto value = input[used++].to_primitive();
                if (masked_) value ^= header_[usize(mask_at_ + (read_ % 4))];
                destination.push(u8(value));
                ++read_;
            }
            if (read_ < length_) return Ok(Progress { used, None() });
            have_    = 0;
            need_    = 2;
            payload_ = false;
            if (opcode_ < 8 && ! fin_) {
                if (used == input.len()) return Ok(Progress { used, None() });
                continue;
            }
            auto kind = opcode_ == 8    ? Kind::Close
                        : opcode_ == 9  ? Kind::Ping
                        : opcode_ == 10 ? Kind::Pong
                                        : *fragmented_;
            if (kind == Kind::Text && rstd::str_::from_utf8(destination.as_slice()).is_err())
                return fail(MessageError::Utf8);
            if (kind == Kind::Close && ! valid_close(destination.as_slice()))
                return fail(MessageError::Close);
            auto bytes = destination.is_empty()
                             ? rstd::bytes::Bytes {}
                             : rstd::bytes::Bytes::copy_from_slice_in(
                                   destination.as_slice(), destination.allocator().clone());
            destination.clear();
            if (opcode_ < 8) fragmented_ = None();
            if (kind == Kind::Close) {
                closed_ = true;
                data_.clear();
            }
            return Ok(Progress { used, Some(Message { kind, rstd::move(bytes) }) });
        }
    }
    auto finish() const -> Result<empty, MessageError> {
        if (failure_.is_some()) return Err(*failure_);
        if (! closed_) return Err(MessageError::Truncated);
        return Ok(empty {});
    }
};

auto validate_message(const Message& message, Limits limits = {}) -> Result<empty, MessageError> {
    auto bytes = message.data.as_slice();
    bool control =
        message.kind == Kind::Close || message.kind == Kind::Ping || message.kind == Kind::Pong;
    if (bytes.len() > limits.frame_bytes || (! control && bytes.len() > limits.message_bytes))
        return Err(MessageError::TooLarge);
    if (control && bytes.len() > usize(125)) return Err(MessageError::TooLarge);
    if (message.kind == Kind::Text && rstd::str_::from_utf8(bytes).is_err())
        return Err(MessageError::Utf8);
    if (message.kind == Kind::Close && ! valid_close(bytes)) return Err(MessageError::Close);
    return Ok(empty {});
}

// Client masking keys must be unpredictable and fresh for each frame.
auto encode(const Message&               message,
            Role                         role,
            Option<Mask>                 mask      = {},
            Limits                       limits    = {},
            rstd::alloc::SharedAllocator allocator = {})
    -> Result<rstd::bytes::Bytes, MessageError> {
    if ((role == Role::Client) != mask.is_some()) return Err(MessageError::Mask);
    auto valid = validate_message(message, limits);
    if (valid.is_err()) return Err(valid.unwrap_err());
    auto                                  bytes  = message.data.as_slice();
    unsigned                              opcode = message.kind == Kind::Text     ? 1
                                                   : message.kind == Kind::Binary ? 2
                                                   : message.kind == Kind::Close  ? 8
                                                   : message.kind == Kind::Ping   ? 9
                                                                                  : 10;
    Vec<u8, rstd::alloc::SharedAllocator> wire(rstd::move(allocator));
    wire.push(u8(128 | opcode));
    auto     size = bytes.len().to_primitive();
    unsigned flag = mask.is_some() ? 128 : 0;
    wire.push(u8(flag | (size < 126 ? unsigned(size) : size <= 65535 ? 126 : 127)));
    unsigned extra = size < 126 ? 0 : size <= 65535 ? 2 : 8;
    for (unsigned i = extra; i > 0; --i)
        wire.push(u8((rstd::uint64_t(size) >> ((i - 1) * 8)) & 255));
    if (mask.is_some())
        for (auto byte : *mask) wire.push(u8(byte));
    usize at;
    for (auto byte : bytes) {
        auto value = byte.to_primitive();
        if (mask.is_some()) value ^= (*mask)[at % usize(4)].get().to_primitive();
        wire.push(u8(value));
        ++at;
    }
    return Ok(rstd::bytes::Bytes::from_vec(rstd::move(wire)));
}
} // namespace liwebsocketo
