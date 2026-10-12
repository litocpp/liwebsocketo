#include <rstd/test/gtest.hpp>
import liwebsocketo;
using namespace rstd::prelude;
using namespace rstd::literals;
using namespace liwebsocketo;

static auto head(ref<str> fields) -> lihttpto::RequestHead {
    auto                         wire = rstd::format("GET /chat HTTP/1.1\r\nHost: x\r\nConnection: "
                                                     "Upgrade\r\nUpgrade: websocket\r\n{}\r\n",
                                                     fields);
    lihttpto::RequestHeadDecoder decoder;
    decoder.feed(wire.as_str().as_bytes()).unwrap();
    return decoder.take().unwrap();
}
static auto client() -> ClientHandshake {
    array<u8, 16> nonce;
    auto          text = "the sample nonce"_str;
    for (usize i; i < usize(16); ++i) nonce[i] = text[i];
    lihttpto::Headers headers;
    headers.add("Authorization"_str, "Bearer test-only"_str).unwrap();
    Vec<String> protocols;
    protocols.push(String::make("fern.v1"_str));
    return ClientHandshake::make(
               "/chat"_str, "localhost"_str, nonce, rstd::move(headers), rstd::move(protocols))
        .unwrap();
}
static auto response(ref<str> extra) -> lihttpto::ResponseHead {
    auto wire = rstd::format("HTTP/1.1 101 Switching Protocols\r\nConnection: "
                             "Upgrade\r\nUpgrade: websocket\r\n{}\r\n",
                             extra);
    return rstd::move(lihttpto::MessageHead::parse(wire.as_str().as_bytes()).unwrap())
        .into_response()
        .unwrap();
}
TEST(Handshake, RfcExampleAndAuthenticatedClient) {
    auto request = client();
    auto text    = rstd::str_::from_utf8(request.request().bytes().as_slice()).unwrap();
    EXPECT_TRUE(text.contains("Authorization: Bearer test-only\r\n"_str));
    lihttpto::RequestHeadDecoder decoder;
    ASSERT_TRUE(decoder.feed(request.request().bytes().as_slice()).is_ok());
    auto server = ServerHandshake::parse(*decoder.take(), Some("fern.v1"_str));
    ASSERT_TRUE(server.is_ok());
    EXPECT_TRUE(*server->headers().get_unique_text("Sec-WebSocket-Accept"_str).unwrap() ==
                "s3pPLMBiTxaQ9kYGzzhZRbK+xOo="_str);
    EXPECT_TRUE(
        request
            .validate(response(
                "Sec-WebSocket-Accept: s3pPLMBiTxaQ9kYGzzhZRbK+xOo=\r\nSec-WebSocket-Protocol: fern.v1\r\n"_str))
            .is_ok());
}
TEST(Handshake, RejectsInvalidKeysVersionsAndProtocols) {
    for (
        auto fields : array<ref<str>, 5> {
            "Sec-WebSocket-Version: 12\r\nSec-WebSocket-Key: dGhlIHNhbXBsZSBub25jZQ==\r\n"_str,
            "Sec-WebSocket-Version: 13\r\nSec-WebSocket-Key: YQ==\r\n"_str,
            "Sec-WebSocket-Version: 13\r\nSec-WebSocket-Key: dGhlIHNhbXBsZSBub25jZQ==\r\nSec-WebSocket-Key: dGhlIHNhbXBsZSBub25jZQ==\r\n"_str,
            "Sec-WebSocket-Version: 13\r\nSec-WebSocket-Key: dGhlIHNhbXBsZSBub25jZQ==\r\nSec-WebSocket-Protocol: one two\r\n"_str,
            "Sec-WebSocket-Version: 13\r\nSec-WebSocket-Key: dGhlIHNhbXBsZSBub25jZQ==\r\nSec-WebSocket-Protocol: one, one\r\n"_str })
        EXPECT_TRUE(ServerHandshake::parse(head(fields)).is_err());
    auto valid = head(
        "Sec-WebSocket-Version: 13\r\nSec-WebSocket-Key: dGhlIHNhbXBsZSBub25jZQ==\r\nSec-WebSocket-Protocol: one\r\n"_str);
    EXPECT_TRUE(ServerHandshake::parse(valid, Some("two"_str)).is_err());
}
TEST(Handshake, RejectsUnsolicitedResponseFields) {
    auto request = client();
    for (
        auto fields : array<ref<str>, 5> {
            "Sec-WebSocket-Accept: wrong\r\n"_str,
            "Sec-WebSocket-Accept: s3pPLMBiTxaQ9kYGzzhZRbK+xOo=\r\nSec-WebSocket-Accept: wrong\r\n"_str,
            "Sec-WebSocket-Accept: s3pPLMBiTxaQ9kYGzzhZRbK+xOo=\r\nSec-WebSocket-Extensions: permessage-deflate\r\n"_str,
            "Sec-WebSocket-Accept: s3pPLMBiTxaQ9kYGzzhZRbK+xOo=\r\nSec-WebSocket-Protocol: other\r\n"_str,
            "Sec-WebSocket-Accept: s3pPLMBiTxaQ9kYGzzhZRbK+xOo=\r\nSec-WebSocket-Protocol: fern.v1, other\r\n"_str })
        EXPECT_TRUE(request.validate(response(fields)).is_err());
}

TEST(Handshake, PureResponseReusesParsedUpgradeOffer) {
    auto                         request = client();
    lihttpto::RequestHeadDecoder decoder;
    decoder.feed(request.request().bytes().as_slice()).unwrap();
    auto parsed    = decoder.take().unwrap();
    auto offer     = lihttpto::UpgradeOffer::parse(parsed).unwrap();
    auto handshake = ServerHandshake::parse(parsed, Some("fern.v1"_str)).unwrap();
    auto bytes     = handshake.response(offer).unwrap();
    auto selected  = rstd::move(lihttpto::MessageHead::parse(bytes.as_slice()).unwrap())
                         .into_response()
                         .unwrap();
    auto protocol  = request.validate(selected).unwrap();
    ASSERT_TRUE(protocol.is_some());
    EXPECT_EQ(protocol->as_str(), "fern.v1"_str);
}

TEST(Handshake, ServerValidatesFinalHeadersAgainstSelectedHandshake) {
    auto request = head(
        "Sec-WebSocket-Version: 13\r\nSec-WebSocket-Key: dGhlIHNhbXBsZSBub25jZQ==\r\nSec-WebSocket-Protocol: fern.v1, other\r\n"_str);
    auto selected = ServerHandshake::parse(request, Some("fern.v1"_str)).unwrap();
    auto valid    = response(
        "Sec-WebSocket-Accept: s3pPLMBiTxaQ9kYGzzhZRbK+xOo=\r\nSec-WebSocket-Protocol: fern.v1\r\nX-Final: yes\r\n"_str);
    EXPECT_TRUE(selected.validate_response_headers(valid.headers).is_ok());
    for (
        auto fields : array<ref<str>, 7> {
            "Sec-WebSocket-Protocol: fern.v1\r\n"_str,
            "Sec-WebSocket-Accept: wrong\r\nSec-WebSocket-Protocol: fern.v1\r\n"_str,
            "Sec-WebSocket-Accept: s3pPLMBiTxaQ9kYGzzhZRbK+xOo=\r\nSec-WebSocket-Accept: s3pPLMBiTxaQ9kYGzzhZRbK+xOo=\r\nSec-WebSocket-Protocol: fern.v1\r\n"_str,
            "Sec-WebSocket-Accept: s3pPLMBiTxaQ9kYGzzhZRbK+xOo=\r\n"_str,
            "Sec-WebSocket-Accept: s3pPLMBiTxaQ9kYGzzhZRbK+xOo=\r\nSec-WebSocket-Protocol: other\r\n"_str,
            "Sec-WebSocket-Accept: s3pPLMBiTxaQ9kYGzzhZRbK+xOo=\r\nSec-WebSocket-Protocol: fern.v1\r\nSec-WebSocket-Protocol: fern.v1\r\n"_str,
            "Sec-WebSocket-Accept: s3pPLMBiTxaQ9kYGzzhZRbK+xOo=\r\nSec-WebSocket-Protocol: fern.v1\r\nSec-WebSocket-Extensions: permessage-deflate\r\n"_str }) {
        auto changed = response(fields);
        EXPECT_TRUE(selected.validate_response_headers(changed.headers).is_err());
    }
    auto none    = ServerHandshake::parse(request).unwrap();
    auto without = response("Sec-WebSocket-Accept: s3pPLMBiTxaQ9kYGzzhZRbK+xOo=\r\n"_str);
    EXPECT_TRUE(none.validate_response_headers(without.headers).is_ok());
    EXPECT_TRUE(none.validate_response_headers(valid.headers).is_err());
}
