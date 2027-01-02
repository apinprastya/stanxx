#include "publisher.h"
#include "fast_batches.h"
#include "internal_message.h"
#include <algorithm>
#include <charconv>
#include <cstring>
#include <fmt/format.h>

namespace stanxx {

namespace {

// Tells those that answer who sent a request.
constexpr std::string_view REQUEST_INFO = "Nats-Request-Info";

// Written in any way that some client could understand as that header.
bool isRequestInfo (std::string_view line) {
    std::string_view name = line.substr (0, line.find (':'));
    while (!name.empty () && (name.back () == ' ' || name.back () == '\t')) {
        name.remove_suffix (1);
    }
    while (!name.empty () && (name.front () == ' ' || name.front () == '\t')) {
        name.remove_prefix (1);
    }
    return std::ranges::equal (name, REQUEST_INFO, [] (char a, char b) {
        const auto lower = [] (char c) {
            return c >= 'A' && c <= 'Z' ? static_cast<char> (c + 'a' - 'A') : c;
        };
        return lower (a) == lower (b);
    });
}

// The headers of a message with the request info at the end, instead of any
// that the client made up. `headers` can be empty.
std::string addRequestInfo (std::string_view headers, std::string_view info) {
    constexpr std::string_view VERSION = "NATS/1.0", END = "\r\n";
    std::string result;
    result.reserve (headers.size () + REQUEST_INFO.size () + info.size () + 16);
    std::string_view lineEnd;
    while (!headers.empty ()) {
        // Some clients also start a new line after a single character.
        const size_t size = std::min (headers.find_first_of (END), headers.size ());
        std::string_view line = headers.substr (0, size);
        headers.remove_prefix (size);
        const std::string_view nextEnd =
        headers.substr (0, headers.starts_with (END) ? 2 : 1);
        headers.remove_prefix (nextEnd.size ());
        // An empty line is the end.
        if (line.empty () && nextEnd == END) {
            break;
        }
        if (isRequestInfo (line)) {
            if (!result.empty ()) {
                // Together with the end of the line before.
                lineEnd = nextEnd;
                continue;
            }
            line = VERSION;
        }
        result += lineEnd;
        result += line;
        lineEnd = nextEnd;
    }
    if (result.empty ()) {
        result = VERSION;
    }
    result += END;
    result += REQUEST_INFO;
    result += ": ";
    result += info;
    result += END;
    result += END;
    return result;
}

} // namespace

bool Publisher::publish (RouteCache& cache, const Message& message, const Hop* last) {
    Routes& routes       = cache.route (message.subject);
    const bool delivered = deliverAll (cache, routes, message);
    return passOn (cache, routes, message, last) || delivered;
}

bool Publisher::passOn (RouteCache& cache,
const Routes& routes,
const Message& message,
const Hop* last) {
    bool delivered = false;
    // Its own pointer, because the routes may be gone after the first request:
    // it can come back to this account.
    if (const auto services = routes.services) {
        for (const auto& service : *services) {
            delivered |= request (cache, service, message, last);
        }
    }
    if (canBeReserved (message.subject) &&
    cache.account ().replies ().owns (message.subject)) {
        // Like in nats-server, this counts even when nobody waits any more.
        delivered = true;
        answer (cache, message, last);
    }
    return delivered;
}

struct Publisher::Hop {
    const Hop* previous;
    const ServiceExport* service;
    // It answers a request to that service.
    bool isAnswer;
    // What the first import on the way allows to tell about the client.
    bool details;
    bool server;
};

bool Publisher::request (RouteCache& cache,
const ServiceRoute& service,
const Message& message,
const Hop* last) {
    const ServiceImport& import = *service.import;
    for (const Hop* hop = last; hop; hop = hop->previous) {
        // The checks at the start can not see all circles: mappings can change
        // the subject, and the subject for an answer can be a service as well.
        if (hop->service == &import.service) {
            return false;
        }
    }
    const bool isFirst = !last || last->isAnswer;
    const Hop hop{ last, &import.service, false, last ? last->details : import.share,
        last ? last->server || (import.share && !isFirst) : import.share };
    const std::string_view via =
    isFirst ? "" : std::string_view (cache.account ().name ());
    const size_t oldHeaders = message.headerLength.value_or (0);
    std::string info        = describe (hop.details, hop.server, via);
    // Streams need the original one.
    if (const auto fast =
        findFastReply (message.reply, message.data.substr (0, oldHeaders))) {
        info.pop_back ();
        info += (info.size () > 1 ? ",\"reply\":" : "\"reply\":") +
        nlohmann::json (*fast).dump (-1, ' ', false, nlohmann::json::error_handler_t::replace) +
        "}";
    }
    std::string data = addRequestInfo (message.data.substr (0, oldHeaders), info);
    const size_t headers = data.size ();
    data += message.data.substr (oldHeaders);

    ServiceReplies& replies = import.target.replies ();
    const std::string reply = message.reply.empty () ?
    "" :
    replies.add ({ &cache.account (), std::string (message.reply), &import.service });
    const bool delivered    = publish (*service.target,
       { import.target.map (service.subject), reply, headers, data, true, message.shownSubject },
       &hop);
    if (!delivered && !reply.empty ()) {
        replies.remove (reply);
    }
    return delivered;
}

void Publisher::answer (RouteCache& cache, const Message& message, const Hop* last) {
    Account& account = cache.account ();
    const auto target = account.replies ().take (message.subject, message.data.empty ());
    if (!target) {
        return;
    }
    const Hop hop{ last, target->service, true, false, false };
    // The requester can answer as well. Confirmations of messages from a
    // consumer have a subject that clients read, so like in nats-server, it
    // stays the same, and needs its own import.
    const bool isAck        = message.reply.starts_with ("$JS.ACK.");
    const std::string reply = message.reply.empty () || isAck ?
    std::string (message.reply) :
    target->account->replies ().add (
    { &account, std::string (message.reply), target->service });
    const bool delivered    = publish (cache.of (*target->account),
       { target->account->map (target->subject), reply, message.headerLength,
       message.data, true, message.shownSubject },
       &hop);
    if (!delivered) {
        account.replies ().remove (message.subject);
        if (!reply.empty () && !isAck) {
            target->account->replies ().remove (reply);
        }
    }
}

namespace {

// A number as text.
class Digits {
    public:
    explicit Digits (size_t value)
    : _size (std::to_chars (_text, _text + sizeof (_text), value).ptr - _text) {
    }
    std::string_view view () const {
        return { _text, _size };
    }

    private:
    char _text[20];
    size_t _size;
};

} // namespace

bool Publisher::deliver (RouteCache& cache, Routes& routes, Route& route, const Message& message) {
    // Not only once per message: a single one can have any number of receivers.
    _shard.flushIfLarge ();
    const Subscriber& subscriber          = *route.subscriber;
    const std::shared_ptr<Output>& target = subscriber.output;
    // Requests and answers do not go on to a third account as plain messages.
    if ((message.isFromService && route.localSubject) || target == _skipped ||
    target->closed.load (std::memory_order_relaxed) ||
    !cache.countMessage (routes, route)) {
        return false;
    }

    if (subscriber.access.requests && !message.reply.empty ()) {
        subscriber.access.requests->add (message.reply);
    }

    std::string_view subject =
    route.localSubject ? std::string_view (*route.localSubject) : message.subject;
    // Requests are found by the subject that they were sent to.
    if (!message.shownSubject.empty () &&
    !(target->internal && target->internal->router)) [[unlikely]] {
        subject = message.shownSubject;
    }
    if (target->internal) [[unlikely]] {
        return queue (target, subject, message);
    }
    std::string_view payload = message.data;
    const bool withHeaders =
    message.headerLength && target->headers.load (std::memory_order_relaxed);
    if (message.headerLength && !withHeaders) {
        // Clients without header support get the bare message.
        payload.remove_prefix (*message.headerLength);
    }

    // <MSG|HMSG> <subject> <id> [reply] [header size] <size>\r\n<payload>\r\n
    // Written by hand, because this runs for every message.
    const Digits headerSize (message.headerLength.value_or (0));
    const Digits size (payload.size ());
    const std::string_view verb = withHeaders ? "HMSG " : "MSG ";
    size_t total = verb.size () + subject.size () + 1 + subscriber.id.size () +
    1 + size.view ().size () + 2 + payload.size () + 2;
    if (!message.reply.empty ()) {
        total += message.reply.size () + 1;
    }
    if (withHeaders) {
        total += headerSize.view ().size () + 1;
    }

    char* out       = _shard.writeMessage (target, total, payload.size ());
    const auto text = [&out] (std::string_view value) {
        std::memcpy (out, value.data (), value.size ());
        out += value.size ();
    };
    text (verb);
    text (subject);
    *out++ = ' ';
    text (subscriber.id);
    *out++ = ' ';
    if (!message.reply.empty ()) {
        text (message.reply);
        *out++ = ' ';
    }
    if (withHeaders) {
        text (headerSize.view ());
        *out++ = ' ';
    }
    text (size.view ());
    text ("\r\n");
    if (!payload.empty ()) {
        text (payload);
    }
    text ("\r\n");
    return true;
}

bool Publisher::queue (const std::shared_ptr<Output>& receiver,
std::string_view subject,
const Message& message) {
    const size_t headers        = message.headerLength.value_or (0);
    const RequestRouter* router = receiver->internal->router;
    std::shared_ptr<Output> other;
    std::string sender;
    if (router) {
        auto found = router->findTarget (subject);
        if (!found) {
            return false;
        }
        other = std::move (found->output);
        // Requests from other accounts say it in their headers.
        if (found->needsSender && !message.isFromService) {
            sender = describe (true, true, "");
        }
    }
    const std::shared_ptr<Output>& target = other ? other : receiver;
    InternalMessage record{ subject, message.reply, message.data.substr (0, headers),
        message.data.substr (headers), sender, false, router != nullptr };
    const size_t queued = target->pending.load (std::memory_order_relaxed) +
    target->slots[_shard.index ()].buffer.size ();
    const size_t limit = target->internal->maxSize;
    if (queued + record.size () > limit) {
        // Only a requester has to know. That also needs memory, so it has to end
        // at some time: after hundreds of thousands that nobody could handle.
        if (message.reply.empty () || queued > 2 * limit) {
            return true;
        }
        record.headers   = {};
        record.data      = {};
        record.sender    = {};
        record.isDropped = true;
    }
    record.write (_shard.write (target, record.size ()));
    return true;
}

} // namespace stanxx
