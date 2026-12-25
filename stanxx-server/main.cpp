#include "server.h"
#include <charconv>
#include <cstdio>
#include <exception>
#include <spdlog/spdlog.h>
#include <string_view>

int main (int argc, char** argv) {
    spdlog::set_level (spdlog::level::err);

    size_t threads = 0;
    if (argc == 3 && std::string_view (argv[1]) == "--threads") {
        const std::string_view value = argv[2];
        const auto [end, error] =
        std::from_chars (value.data (), value.data () + value.size (), threads);
        if (error != std::errc () || end != value.data () + value.size () || threads > 1024) {
            std::fprintf (stderr, "invalid number of threads: %s\n", argv[2]);
            return 2;
        }
    } else if (argc != 1) {
        std::fprintf (
        stderr, "usage: %s [--threads <number, 0 = one per CPU>]\n", argv[0]);
        return 2;
    }

    try {
        stanxx::Server server ({}, threads);
        server.listen ("0.0.0.0", 4222);
        server.run ();
    } catch (const std::exception& e) {
        spdlog::error ("{}", e.what ());
        return 1;
    }
    return 0;
}
