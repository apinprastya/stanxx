#pragma once

#include "buffer.h"

namespace stanxx {

// Where the outgoing bytes of a client end up.
class MessageSink {
    public:
    virtual ~MessageSink ()            = default;
    virtual void queue (Buffer&& data) = 0;
};

} // namespace stanxx
