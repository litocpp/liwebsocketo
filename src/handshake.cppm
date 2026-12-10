module;
#include <rstd/enum.hpp>

export module liwebsocketo:handshake;
export import lihttpto;
export import rstd;
export import licrypto;

using namespace rstd::prelude;
using namespace rstd::literals;

export namespace liwebsocketo
{
class HandshakeError {
    RSTD_ENUM(HandshakeError,
              (Request, ()),
              (Version, ()),
              (Key, ()),
              (Accept, ()),
              (Protocol, ()),
              (Extensions, ()),
              (Header, ()),
              (Upgrade, ()),
              (Crypto, (licrypto::Error source;)))
};

auto accept_key(ref<str> key) -> Result<String, HandshakeError> {
    auto hash = licrypto::Sha1::make();
    if (hash.is_err()) return Err(HandshakeError::Crypto(rstd::move(hash).unwrap_err()));
    auto first = hash->update(key.as_bytes());
    if (first.is_err()) return Err(HandshakeError::Crypto(rstd::move(first).unwrap_err()));
    auto second = hash->update("258EAFA5-E914-47DA-95CA-C5AB0DC85B11"_str.as_bytes());
    if (second.is_err()) return Err(HandshakeError::Crypto(rstd::move(second).unwrap_err()));
    auto digest = rstd::move(*hash).finalize();
    if (digest.is_err()) return Err(HandshakeError::Crypto(rstd::move(digest).unwrap_err()));
    return Ok(licrypto::base64_encode(digest->as_slice()));
}

auto offered_protocols(const lihttpto::Headers& headers) -> Result<Vec<String>, HandshakeError> {
    Vec<String> result;
    for (const auto& field : headers) {
        if (! field.name.matches("sec-websocket-protocol"_str)) continue;
        auto tokens = field.value.tokens();
        if (tokens.is_err()) return Err(HandshakeError::Protocol());
        for (auto& token : *tokens) {
            auto text = token.as_str();
            for (const auto& existing : result)
                if (existing.as_str() == text) return Err(HandshakeError::Protocol());
            result.push(rstd::move(token));
        }
    }
    return Ok(rstd::move(result));
}

} // namespace liwebsocketo

auto response_protocol(const lihttpto::Headers& headers, ref<str> expected_accept)
    -> Result<Option<String>, liwebsocketo::HandshakeError> {
    using liwebsocketo::HandshakeError;
    auto accept = headers.get_unique_text("sec-websocket-accept"_str);
    if (accept.is_err() || accept->is_none() || (*accept)->trim_ascii() != expected_accept)
        return Err(HandshakeError::Accept());
    if (headers.contains("sec-websocket-extensions"_str)) return Err(HandshakeError::Extensions());
    auto protocol = headers.get_unique_text("sec-websocket-protocol"_str);
    if (protocol.is_err()) return Err(HandshakeError::Protocol());
    if (protocol->is_none()) return Ok<Option<String>>(None());
    auto selected = (*protocol)->trim_ascii();
    if (lihttpto::HeaderName::make(selected).is_err()) return Err(HandshakeError::Protocol());
    return Ok(Some(String::make(selected)));
}

export namespace liwebsocketo
{

class ServerHandshake {
    lihttpto::Headers headers_;
    Option<String>    protocol_;
    ServerHandshake(lihttpto::Headers headers, Option<String> protocol)
        : headers_(rstd::move(headers)), protocol_(rstd::move(protocol)) {}

public:
    static auto parse(const lihttpto::RequestHead& head, Option<ref<str>> protocol = {})
        -> Result<ServerHandshake, HandshakeError> {
        if (head.line.method != lihttpto::KnownMethod::Get ||
            head.line.version != lihttpto::Version::Http11)
            return Err(HandshakeError::Request());
        auto version = head.headers.get_unique_text("sec-websocket-version"_str);
        if (version.is_err() || version->is_none() || (*version)->trim_ascii() != "13"_str)
            return Err(HandshakeError::Version());
        auto key = head.headers.get_unique_text("sec-websocket-key"_str);
        if (key.is_err() || key->is_none()) return Err(HandshakeError::Key());
        auto text = (*key)->trim_ascii();
        if (text.len() != usize(24)) return Err(HandshakeError::Key());
        auto decoded = licrypto::base64_decode(text);
        if (decoded.is_err() || decoded->len() != usize(16)) return Err(HandshakeError::Key());
        auto protocols = offered_protocols(head.headers);
        if (protocols.is_err()) return Err(protocols.unwrap_err());
        if (protocol.is_some()) {
            bool found = false;
            for (const auto& offered : *protocols) found = found || offered.as_str() == *protocol;
            if (! found) return Err(HandshakeError::Protocol());
        }
        lihttpto::Headers headers;
        auto              accepted = accept_key(text);
        if (accepted.is_err()) return Err(rstd::move(accepted).unwrap_err());
        headers.add("Sec-WebSocket-Accept"_str, accepted->as_str()).unwrap();
        if (protocol.is_some()) headers.add("Sec-WebSocket-Protocol"_str, *protocol).unwrap();
        return Ok(ServerHandshake { rstd::move(headers),
                                    protocol.is_some() ? Some(String::make(*protocol))
                                                       : None<String>() });
    }
    auto response(const lihttpto::UpgradeOffer& offer) const
        -> Result<rstd::bytes::Bytes, HandshakeError> {
        auto result =
            offer.response(lihttpto::UpgradeProtocol::make("websocket"_str).unwrap(), headers_);
        if (result.is_err()) return Err(HandshakeError::Upgrade());
        return Ok(rstd::move(result).unwrap());
    }
    auto headers() const -> const lihttpto::Headers& { return headers_; }
    auto protocol() const -> const Option<String>& { return protocol_; }
    auto validate_response_headers(const lihttpto::Headers& headers) const
        -> Result<empty, HandshakeError> {
        auto accept   = headers_.get_unique_text("sec-websocket-accept"_str).unwrap().unwrap();
        auto selected = response_protocol(headers, accept);
        if (selected.is_err()) return Err(selected.unwrap_err());
        if (selected->is_some() != protocol_.is_some() ||
            (protocol_.is_some() && (**selected).as_str() != protocol_->as_str()))
            return Err(HandshakeError::Protocol());
        return Ok(empty {});
    }
};

auto validate_client_handshake(const lihttpto::Headers& headers, const Vec<String>& protocols)
    -> Result<empty, HandshakeError> {
    if (lihttpto::validate_upgrade_headers(headers).is_err()) return Err(HandshakeError::Upgrade());
    for (auto name : array<ref<str>, 5> { "sec-websocket-key"_str,
                                          "sec-websocket-version"_str,
                                          "sec-websocket-protocol"_str,
                                          "sec-websocket-extensions"_str,
                                          "sec-websocket-accept"_str })
        if (headers.contains(name)) return Err(HandshakeError::Header());
    for (usize i {}; i < protocols.len(); ++i) {
        if (lihttpto::HeaderName::make(protocols[i].as_str()).is_err())
            return Err(HandshakeError::Protocol());
        for (usize j {}; j < i; ++j)
            if (protocols[i] == protocols[j]) return Err(HandshakeError::Protocol());
    }
    return Ok(empty {});
}
class ClientHandshake {
    lihttpto::UpgradeRequest request_;
    String                   accept_;
    Vec<String>              protocols_;
    ClientHandshake(lihttpto::UpgradeRequest request, String accept, Vec<String> protocols)
        : request_(rstd::move(request)),
          accept_(rstd::move(accept)),
          protocols_(rstd::move(protocols)) {}

public:
    // The connector must supply a fresh, cryptographically random nonce for every
    // attempt.
    static auto make(ref<str>          target,
                     ref<str>          host,
                     array<u8, 16>     nonce,
                     lihttpto::Headers headers   = {},
                     Vec<String>       protocols = {}) -> Result<ClientHandshake, HandshakeError> {
        auto valid = validate_client_handshake(headers, protocols);
        if (valid.is_err()) return Err(valid.unwrap_err());
        auto key = licrypto::base64_encode(nonce.as_slice());
        headers.add("Sec-WebSocket-Key"_str, key.as_str()).unwrap();
        headers.add("Sec-WebSocket-Version"_str, "13"_str).unwrap();
        String joined;
        for (const auto& protocol : protocols) {
            if (! joined.is_empty()) joined.push_str(", "_str);
            joined.push_str(protocol.as_str());
        }
        if (! joined.is_empty())
            headers.add("Sec-WebSocket-Protocol"_str, joined.as_str()).unwrap();
        auto request = lihttpto::UpgradeRequest::make(
            lihttpto::Method(lihttpto::KnownMethod::Get),
            target,
            host,
            lihttpto::UpgradeProtocol::make("websocket"_str).unwrap(),
            headers);
        if (request.is_err()) return Err(HandshakeError::Upgrade());
        auto accepted = accept_key(key.as_str());
        if (accepted.is_err()) return Err(rstd::move(accepted).unwrap_err());
        return Ok(ClientHandshake {
            rstd::move(request).unwrap(), rstd::move(accepted).unwrap(), rstd::move(protocols) });
    }
    auto request() const -> const lihttpto::UpgradeRequest& { return request_; }
    auto validate(const lihttpto::ResponseHead& response) const
        -> Result<Option<String>, HandshakeError> {
        if (request_.validate(response).is_err()) return Err(HandshakeError::Upgrade());
        auto protocol = response_protocol(response.headers, accept_.as_str());
        if (protocol.is_err()) return Err(protocol.unwrap_err());
        if (protocol->is_none()) return Ok<Option<String>>(None());
        for (const auto& offered : protocols_)
            if ((**protocol).as_str() == offered.as_str()) return Ok(rstd::move(protocol).unwrap());
        return Err(HandshakeError::Protocol());
    }
};
} // namespace liwebsocketo

export namespace rstd
{
template<>
struct Impl<fmt::Display, liwebsocketo::HandshakeError> : ImplBase<liwebsocketo::HandshakeError> {
    auto fmt(fmt::Formatter& formatter) const -> bool {
        const auto& value = this->self();
        if (value.is_Crypto())
            return formatter.write_fmt(
                fmt::Arguments::make("WebSocket accept key: {}", value.as_Crypto().source));
        return formatter.write_str("invalid WebSocket handshake"_str);
    }
};
template<>
struct Impl<fmt::Debug, liwebsocketo::HandshakeError> : ImplBase<liwebsocketo::HandshakeError> {
    auto fmt(fmt::Formatter& formatter) const -> bool {
        return as<fmt::Display>(this->self()).fmt(formatter);
    }
};
template<>
struct Impl<error::Error, liwebsocketo::HandshakeError> : ImplBase<liwebsocketo::HandshakeError> {
    auto source() const noexcept -> Option<error::ErrorRef> {
        const auto& value = this->self();
        if (value.is_Crypto()) return Some(dyn<error::Error>::from_ref(value.as_Crypto().source));
        return None();
    }
};
} // namespace rstd
