#include <rstd/test/gtest.hpp>
import liwebsocketo;
using namespace rstd::prelude;
using namespace rstd::literals;
using namespace liwebsocketo;

static auto message(Kind kind, ref<str> text) -> Message {
    return { kind, rstd::bytes::Bytes::copy_from_slice(text.as_bytes()) };
}
template<rstd::size_t N>
static auto bytes(const rstd::uint8_t (&input)[N]) -> rstd::bytes::Bytes {
    Vec<u8> result;
    for (auto value : input) result.push(u8(value));
    return rstd::bytes::Bytes::copy_from_slice(result.as_slice());
}
TEST(Message, MaskedRoundtripAtEverySplit) {
    auto original = message(Kind::Text, "Hello"_str);
    Mask mask { u8(0x37), u8(0xfa), u8(0x21), u8(0x3d) };
    auto wire = encode(original, Role::Client, Some(mask)).unwrap();
    EXPECT_TRUE(
        wire.as_slice() ==
        bytes({ 0x81, 0x85, 0x37, 0xfa, 0x21, 0x3d, 0x7f, 0x9f, 0x4d, 0x51, 0x58 }).as_slice());
    for (usize split; split < wire.len(); ++split) {
        Decoder decoder(Role::Server);
        auto    first = decoder.feed(slice<u8>::from_raw_parts(wire.data(), split));
        ASSERT_TRUE(first.is_ok() && first->message.is_none());
        EXPECT_TRUE(first->consumed == split);
        auto rest = decoder.feed(
            slice<u8>::from_raw_parts(wire.data() + split.to_primitive(), wire.len() - split));
        ASSERT_TRUE(rest.is_ok() && rest->message.is_some());
        EXPECT_TRUE(rest->message->data.as_slice() == original.data.as_slice());
    }
}
TEST(Message, PayloadAndWireUseTheSuppliedAllocator) {
    using rstd::alloc::SharedAllocator;
    using rstd::alloc::VirtualMemoryAllocator;
    auto writer   = rstd::sync::Arc<VirtualMemoryAllocator>::make();
    auto reader   = rstd::sync::Arc<VirtualMemoryAllocator>::make();
    auto original = message(Kind::Binary, "shared payload"_str);
    {
        auto wire =
            encode(original, Role::Server, {}, {}, SharedAllocator::make(writer.clone())).unwrap();
        EXPECT_TRUE(writer->statistics().mapped_bytes > usize());
        auto payload = [&] {
            Decoder decoder(Role::Client, {}, SharedAllocator::make(reader.clone()));
            return decoder.feed(wire.as_slice()).unwrap().message.unwrap().data.clone();
        }();
        EXPECT_TRUE(payload.as_slice() == original.data.as_slice());
        EXPECT_TRUE(reader->statistics().mapped_bytes > usize());
    }
    EXPECT_EQ(writer->statistics().mapped_bytes, usize());
    EXPECT_EQ(reader->statistics().mapped_bytes, usize());
}
TEST(Message, FragmentedUtf8WithInterleavedPing) {
    auto    wire = bytes({ 0x01, 0x01, 0xe2, 0x89, 0x01, 0x3f, 0x80, 0x02, 0x82, 0xac });
    Decoder decoder(Role::Client);
    auto    ping = decoder.feed(wire.as_slice());
    ASSERT_TRUE(ping.is_ok() && ping->message.is_some());
    EXPECT_TRUE(ping->message->kind == Kind::Ping);
    EXPECT_TRUE(ping->consumed == usize(6));
    wire.advance(ping->consumed);
    auto text = decoder.feed(wire.as_slice());
    ASSERT_TRUE(text.is_ok() && text->message.is_some());
    EXPECT_TRUE(text->message->kind == Kind::Text);
    EXPECT_TRUE(text->message->data.as_slice() == bytes({ 0xe2, 0x82, 0xac }).as_slice());
}
TEST(Message, RejectsMalformedFramesAndStickyFailure) {
    for (const auto& wire : array<rstd::bytes::Bytes, 8> { bytes({ 0xc1, 0x00 }),
                                                           bytes({ 0x83, 0x00 }),
                                                           bytes({ 0x80, 0x00 }),
                                                           bytes({ 0x09, 0x00 }),
                                                           bytes({ 0x89, 0x7e, 0x00, 0x7e }),
                                                           bytes({ 0x82, 0x7e, 0x00, 0x01 }),
                                                           bytes({ 0x81, 0x01, 0xff }),
                                                           bytes({ 0x88, 0x01, 0x00 }) }) {
        Decoder decoder(Role::Client);
        EXPECT_TRUE(decoder.feed(wire.as_slice()).is_err());
        EXPECT_TRUE(decoder.feed(bytes({ 0x81, 0x00 }).as_slice()).is_err());
    }
    Decoder server(Role::Server);
    EXPECT_TRUE(server.feed(bytes({ 0x81, 0x00 }).as_slice()).unwrap_err() == MessageError::Mask);
    Decoder client(Role::Client);
    EXPECT_TRUE(client.feed(bytes({ 0x81, 0x80, 0, 0, 0, 0 }).as_slice()).unwrap_err() ==
                MessageError::Mask);
}
TEST(Message, BoundsFramesAndAccumulatedMessagesBeforePayload) {
    Decoder decoder(Role::Client, Limits { usize(8), usize(8) });
    EXPECT_TRUE(decoder.feed(bytes({ 0x82, 0x09 }).as_slice()).unwrap_err() ==
                MessageError::TooLarge);
    ASSERT_TRUE(decoder.limit_violation().is_some());
    EXPECT_EQ(decoder.limit_violation()->kind, LimitKind::Frame);
    EXPECT_EQ(decoder.limit_violation()->maximum, u64(8));
    EXPECT_EQ(decoder.limit_violation()->observed, u64(9));
    Decoder fragmented(Role::Client, Limits { usize(8), usize(8) });
    EXPECT_TRUE(fragmented.feed(bytes({ 0x02, 0x05, 1, 2, 3, 4, 5 }).as_slice()).is_ok());
    EXPECT_TRUE(fragmented.feed(bytes({ 0x80, 0x04 }).as_slice()).unwrap_err() ==
                MessageError::TooLarge);
    ASSERT_TRUE(fragmented.limit_violation().is_some());
    EXPECT_EQ(fragmented.limit_violation()->kind, LimitKind::Message);
    EXPECT_EQ(fragmented.limit_violation()->maximum, u64(8));
    EXPECT_EQ(fragmented.limit_violation()->observed, u64(9));
    Decoder large(Role::Client);
    EXPECT_TRUE(
        large.feed(bytes({ 0x82, 0x7f, 0x80, 0, 0, 0, 0, 0, 0, 0 }).as_slice()).unwrap_err() ==
        MessageError::Length);
}
TEST(Message, CloseRequiresValidCodeAndUtf8) {
    for (const auto& wire : array<rstd::bytes::Bytes, 3> { bytes({ 0x88, 2, 0x03, 0xed }),
                                                           bytes({ 0x88, 2, 0x13, 0x88 }),
                                                           bytes({ 0x88, 3, 0x03, 0xe8, 0xff }) }) {
        Decoder decoder(Role::Client);
        EXPECT_TRUE(decoder.feed(wire.as_slice()).unwrap_err() == MessageError::Close);
    }
    Decoder decoder(Role::Client);
    EXPECT_TRUE(decoder.finish().is_err());
    auto close = decoder.feed(bytes({ 0x88, 2, 0x03, 0xe8 }).as_slice());
    ASSERT_TRUE(close.is_ok() && close->message.is_some());
    EXPECT_TRUE(close->message->kind == Kind::Close);
    EXPECT_TRUE(decoder.finish().is_ok());
    EXPECT_TRUE(decoder.feed({}).unwrap_err() == MessageError::Closed);
}
TEST(Message, ExtendedLengthsAndEncoderValidation) {
    for (auto size : array<usize, 3> { usize(125), usize(126), usize(65536) }) {
        Vec<u8> data;
        data.resize(size, u8('x'));
        Message original { Kind::Binary, rstd::bytes::Bytes::copy_from_slice(data.as_slice()) };
        auto    wire = encode(original, Role::Server).unwrap();
        Decoder decoder(Role::Client);
        auto    result = decoder.feed(wire.as_slice());
        ASSERT_TRUE(result.is_ok() && result->message.is_some());
        EXPECT_TRUE(result->message->data.as_slice() == data.as_slice());
    }
    EXPECT_TRUE(encode(message(Kind::Text, "x"_str), Role::Client).is_err());
    EXPECT_TRUE(
        encode(message(Kind::Text, "long"_str), Role::Server, {}, Limits { usize(3), usize(3) })
            .is_err());
    Message invalid { Kind::Close, bytes({ 0x03, 0xed }) };
    EXPECT_TRUE(encode(invalid, Role::Server).is_err());
}
