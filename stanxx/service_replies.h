#pragma once

#include "subject.h"
#include <array>
#include <chrono>
#include <cstddef>
#include <list>
#include <mutex>
#include <optional>
#include <string>
#include <string_view>
#include <unordered_map>

namespace stanxx {

class Account;

// Requests that other accounts may send to this one.
struct ServiceExport {
    // How long a request can be answered, counted from the last answer.
    std::chrono::milliseconds expires{ std::chrono::minutes (2) };
    // Until an empty one comes. Otherwise there is only one answer.
    bool manyAnswers{};
};

// Where the answers to requests from other accounts go. Those that answer only
// see a random subject, "_R_.<account>.<request>", and nothing of the other
// account. Can be used from any thread.
class ServiceReplies {
    public:
    struct Target {
        Account* account;
        std::string subject;
        const ServiceExport* service;
    };

    // `maxBytes` limits the memory: beyond that, the oldest are forgotten.
    explicit ServiceReplies (size_t maxBytes = 128 * 1024 * 1024);

    // Returns the subject for the answer.
    std::string add (Target target);
    // Whether the subject was made here. Those without a target any more count
    // as well.
    bool owns (std::string_view subject) const {
        return subject.starts_with (_prefix);
    }
    // For an answer. Forgets the target when no other one may follow.
    std::optional<Target> take (std::string_view subject, bool isLast);
    void remove (std::string_view subject);
    size_t size () const;

    private:
    using Clock = std::chrono::steady_clock;
    struct Request {
        std::string subject;
        Target target;
        Clock::time_point expires;
    };
    // Several, so that threads rarely wait for each other.
    struct Part {
        mutable std::mutex mutex;
        // Those used longest ago first.
        std::list<Request> requests;
        // The keys are part of the requests.
        std::unordered_map<std::string_view, std::list<Request>::iterator> bySubject;
        size_t bytes{};

        void erase (std::list<Request>::iterator request);
    };
    const std::string _prefix;
    const size_t _maxBytes;
    std::array<Part, 16> _parts;

    static size_t sizeOf (const Request& request);
    Part& partOf (std::string_view subject) {
        return _parts[SubjectHash{}(subject) % _parts.size ()];
    }
};

} // namespace stanxx
