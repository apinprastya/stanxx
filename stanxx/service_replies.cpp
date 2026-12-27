#include "service_replies.h"
#include <random>
#include <utility>

namespace stanxx {

namespace {

// Nobody should be able to guess the subject for an answer.
void appendRandom (std::string& text) {
    static constexpr std::string_view CHARACTERS =
    "0123456789ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz";
    static thread_local std::mt19937_64 random{ [] {
        std::random_device device;
        std::seed_seq seed{ device (), device (), device (), device (),
            device (), device (), device (), device () };
        return std::mt19937_64 (seed);
    }() };
    uint64_t value = random ();
    for (int i = 0; i < 6; i++) {
        text += CHARACTERS[value % CHARACTERS.size ()];
        value /= CHARACTERS.size ();
    }
}

std::string makePrefix () {
    std::string result = "_R_.";
    appendRandom (result);
    return result + '.';
}

} // namespace

ServiceReplies::ServiceReplies (size_t maxBytes)
: _prefix (makePrefix ()), _maxBytes (maxBytes) {
}

size_t ServiceReplies::sizeOf (const Request& request) {
    return request.target.subject.size () + 240;
}

void ServiceReplies::Part::erase (std::list<Request>::iterator request) {
    bytes -= sizeOf (*request);
    bySubject.erase (request->subject);
    requests.erase (request);
}

std::string ServiceReplies::add (Target target) {
    const auto now = Clock::now ();
    while (true) {
        std::string subject = _prefix;
        appendRandom (subject);
        Part& part = partOf (subject);
        const std::lock_guard lock (part.mutex);
        while (!part.requests.empty () && part.requests.front ().expires < now) {
            part.erase (part.requests.begin ());
        }
        if (part.bySubject.contains (subject)) {
            continue;
        }
        const auto expires = now + target.service->expires;
        part.requests.push_back ({ subject, std::move (target), expires });
        const auto added = std::prev (part.requests.end ());
        part.bySubject.emplace (added->subject, added);
        part.bytes += sizeOf (*added);
        // Never the new one.
        while (part.bytes > _maxBytes / _parts.size () && part.requests.size () > 1) {
            part.erase (part.requests.begin ());
        }
        return subject;
    }
}

std::optional<ServiceReplies::Target>
ServiceReplies::take (std::string_view subject, bool isLast) {
    Part& part = partOf (subject);
    const std::lock_guard lock (part.mutex);
    const auto it = part.bySubject.find (subject);
    if (it == part.bySubject.end ()) {
        return std::nullopt;
    }
    const auto request = it->second;
    const auto now     = Clock::now ();
    if (request->expires < now) {
        part.erase (request);
        return std::nullopt;
    }
    if (isLast || !request->target.service->manyAnswers) {
        Target target = request->target;
        part.erase (request);
        return target;
    }
    request->expires = now + request->target.service->expires;
    part.requests.splice (part.requests.end (), part.requests, request);
    return request->target;
}

void ServiceReplies::remove (std::string_view subject) {
    Part& part = partOf (subject);
    const std::lock_guard lock (part.mutex);
    if (const auto it = part.bySubject.find (subject); it != part.bySubject.end ()) {
        part.erase (it->second);
    }
}

size_t ServiceReplies::size () const {
    size_t result = 0;
    for (const auto& part : _parts) {
        const std::lock_guard lock (part.mutex);
        result += part.requests.size ();
    }
    return result;
}

} // namespace stanxx
