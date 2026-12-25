#include "server.h"
#include <exception>
#include <spdlog/spdlog.h>

int main () {
    spdlog::set_level (spdlog::level::err);
    try {
        stanxx::Server server;
        server.listen ("0.0.0.0", 4222);
        server.run ();
    } catch (const std::exception& e) {
        spdlog::error ("{}", e.what ());
        return 1;
    }
    return 0;
}
