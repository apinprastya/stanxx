#pragma once

#include <vector>

namespace stanxx {

// Where a client puts its outgoing bytes.
class MessageSink {
    public:
    virtual ~MessageSink ()                       = default;
    virtual void queue (std::vector<char>&& data) = 0;
};

} // namespace stanxx
