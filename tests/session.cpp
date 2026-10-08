#include <rstd/test/gtest.hpp>
import liwebsocketo;
using namespace rstd::prelude;
using namespace rstd::literals;
using namespace liwebsocketo;

static auto message(Kind kind, ref<str> text) -> Message {
    return { kind, rstd::bytes::Bytes::copy_from_slice(text.as_bytes()) };
}
static auto receive(Session& session, const Message& input) -> Progress {
    auto wire = encode(input, Role::Server).unwrap();
    return session.receive(wire.as_slice()).unwrap();
}
static auto decoded(const Outbound& frame) -> Message {
    Decoder decoder(Role::Server);
    return decoder.feed(frame.bytes.as_slice()).unwrap().message.take().unwrap();
}

TEST(Session, PongIsAutomaticBoundedAndPrioritized) {
    Session session(Role::Client);
    auto    first = session.send(message(Kind::Text, "active"_str)).unwrap();
    EXPECT_TRUE(receive(session, message(Kind::Ping, "one"_str)).message.is_none());
    EXPECT_TRUE(receive(session, message(Kind::Ping, "two"_str)).message.is_none());
    EXPECT_TRUE(session.next_control().unwrap_err() == SessionError::Busy);
    EXPECT_TRUE(session.send(message(Kind::Text, "blocked"_str)).unwrap_err() ==
                SessionError::Busy);
    ASSERT_TRUE(session.written(first.ticket).is_ok());
    auto pong  = session.next_control().unwrap().take().unwrap();
    auto reply = decoded(pong);
    EXPECT_TRUE(reply.kind == Kind::Pong);
    EXPECT_TRUE(reply.data.as_slice() == "two"_str.as_bytes());
    ASSERT_TRUE(session.written(pong.ticket).is_ok());
    EXPECT_TRUE(session.next_control().unwrap().is_none());
    EXPECT_TRUE(session.send(message(Kind::Text, "ready"_str)).is_ok());
}

TEST(Session, PeerCloseWaitsForWrittenReply) {
    Session session(Role::Client);
    auto    data = session.send(message(Kind::Text, "in flight"_str)).unwrap();
    auto    peer = receive(session, message(Kind::Close, ""_str));
    EXPECT_TRUE(peer.message->kind == Kind::Close);
    EXPECT_TRUE(session.state() == SessionState::Closing);
    EXPECT_TRUE(session.send(message(Kind::Text, "late"_str)).is_err());
    ASSERT_TRUE(session.written(data.ticket).is_ok());
    auto reply = session.next_control().unwrap().take().unwrap();
    EXPECT_TRUE(decoded(reply).kind == Kind::Close);
    EXPECT_TRUE(session.state() == SessionState::Closing);
    ASSERT_TRUE(session.written(reply.ticket).is_ok());
    EXPECT_TRUE(session.state() == SessionState::Closed);
    EXPECT_TRUE(session.eof().is_ok());
}

TEST(Session, LocalAndSimultaneousCloseRequireBothDirections) {
    for (bool simultaneous : array<bool, 2> { false, true }) {
        Session session(Role::Client);
        ASSERT_TRUE(session.close().is_ok());
        EXPECT_TRUE(session.close().is_ok());
        auto close = session.next_control().unwrap().take().unwrap();
        if (simultaneous) receive(session, message(Kind::Close, ""_str));
        EXPECT_TRUE(session.state() == SessionState::Closing);
        EXPECT_TRUE(session.written(close.ticket).is_ok());
        if (! simultaneous) {
            EXPECT_TRUE(session.state() == SessionState::Closing);
            receive(session, message(Kind::Close, ""_str));
        }
        EXPECT_TRUE(session.state() == SessionState::Closed);
    }
}

TEST(Session, WritesAreSerializedAndCompletionCannotBeReplayed) {
    Session session(Role::Client);
    auto    first = session.send(message(Kind::Text, "first"_str)).unwrap();
    EXPECT_TRUE(session.send(message(Kind::Binary, "second"_str)).unwrap_err() ==
                SessionError::Busy);
    EXPECT_TRUE(session.written(first.ticket + u64(1)).unwrap_err() == SessionError::StaleWrite);
    EXPECT_TRUE(session.written(first.ticket).is_ok());
    auto next = session.send(message(Kind::Text, "next"_str)).unwrap();
    EXPECT_TRUE(session.written(first.ticket).unwrap_err() == SessionError::StaleWrite);
    EXPECT_TRUE(session.written(next.ticket).is_ok());
}

TEST(Session, PingIsAnsweredUntilPeerCloseArrives) {
    Session session(Role::Client);
    receive(session, message(Kind::Ping, "before"_str));
    ASSERT_TRUE(session.close().is_ok());
    auto close = session.next_control().unwrap().take().unwrap();
    EXPECT_TRUE(decoded(close).kind == Kind::Close);
    ASSERT_TRUE(session.written(close.ticket).is_ok());
    auto before = session.next_control().unwrap().take().unwrap();
    EXPECT_TRUE(decoded(before).data.as_slice() == "before"_str.as_bytes());
    ASSERT_TRUE(session.written(before.ticket).is_ok());
    receive(session, message(Kind::Ping, "after"_str));
    auto after = session.next_control().unwrap().take().unwrap();
    EXPECT_TRUE(decoded(after).kind == Kind::Pong);
    EXPECT_TRUE(decoded(after).data.as_slice() == "after"_str.as_bytes());
    ASSERT_TRUE(session.written(after.ticket).is_ok());
    receive(session, message(Kind::Close, ""_str));
    EXPECT_TRUE(session.state() == SessionState::Closed);
}

TEST(Session, CloseDeadlineCoversBlockedWriterAndMissingPeer) {
    for (bool blocked : array<bool, 2> { false, true }) {
        Session session(Role::Client, {}, rstd::time::Duration {});
        if (blocked) EXPECT_TRUE(session.send(message(Kind::Text, "busy"_str)).is_ok());
        EXPECT_TRUE(session.close().is_ok());
        EXPECT_TRUE(session.check_timeout().unwrap_err() == SessionError::Timeout);
        EXPECT_TRUE(session.state() == SessionState::Failed);
        EXPECT_TRUE(session.next_control().is_err());
    }
}

TEST(Session, FailureAndEofAreTerminal) {
    Session session(Role::Client);
    auto    output = session.send(message(Kind::Text, "pending"_str)).unwrap();
    session.fail();
    session.fail();
    EXPECT_TRUE(session.written(output.ticket).is_err());
    EXPECT_TRUE(session.send(message(Kind::Text, "late"_str)).is_err());
    Session truncated(Role::Client);
    EXPECT_TRUE(truncated.eof().unwrap_err() == SessionError::Transport);
    EXPECT_TRUE(truncated.state() == SessionState::Failed);
    Session invalid(Role::Server);
    auto    unmasked = encode(message(Kind::Text, "bad"_str), Role::Server).unwrap();
    EXPECT_TRUE(invalid.receive(unmasked.as_slice()).unwrap_err() == SessionError::Protocol);
    EXPECT_TRUE(*invalid.protocol_error() == MessageError::Mask);
    EXPECT_TRUE(invalid.state() == SessionState::Failed);
}

TEST(Session, RejectedOutboundDoesNotPoisonOpenSession) {
    Session session(Role::Client, Limits { usize(3), usize(3) });
    EXPECT_TRUE(session.send(message(Kind::Text, "long"_str)).is_err());
    EXPECT_TRUE(session.close(message(Kind::Close, "x"_str).data).is_err());
    EXPECT_TRUE(session.send(message(Kind::Close, ""_str)).is_err());
    EXPECT_TRUE(session.send(message(Kind::Pong, ""_str)).is_err());
    EXPECT_TRUE(session.state() == SessionState::Open);
    EXPECT_TRUE(session.send(message(Kind::Text, "ok"_str)).is_ok());
}
