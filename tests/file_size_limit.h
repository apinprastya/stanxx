#pragma once

#include <csignal>
#include <cstdint>
#include <sys/resource.h>

// The largest size of files, for this whole program. Writing more
// fails, like on a full disk.
class FileSizeLimit {
    public:
    explicit FileSizeLimit (uint64_t size) {
        std::signal (SIGXFSZ, SIG_IGN);
        ::getrlimit (RLIMIT_FSIZE, &_before);
        rlimit limit   = _before;
        limit.rlim_cur = size;
        ::setrlimit (RLIMIT_FSIZE, &limit);
    }
    ~FileSizeLimit () {
        ::setrlimit (RLIMIT_FSIZE, &_before);
    }

    private:
    rlimit _before{};
};
