#include "options.h"
#include "server.h"
#include <cstdio>
#include <cstdlib>
#include <exception>
#include <spdlog/spdlog.h>

int main (int argc, char** argv) {
    spdlog::set_level (spdlog::level::err);

    stanxx::Options options;
    try {
        options = stanxx::parseOptions (
        std::span<const char* const> (argv, argc).subspan (argc > 0 ? 1 : 0),
        [] (const char* name) { return std::getenv (name); });
    } catch (const stanxx::OptionsError& e) {
        std::fprintf (stderr, "%s\nTry --help.\n", e.what ());
        return 2;
    }
    if (options.help) {
        std::fputs (stanxx::OPTIONS_HELP, stdout);
        return 0;
    }

    try {
        stanxx::Server server ({}, options.threads, options.credentials);
        server.listen (options.address, options.port);
        std::fprintf (stderr, "Listening on %s port %d. %s\n",
        options.address.c_str (), server.port (),
        options.credentials.required () ?
        "Clients must log in." :
        "No login needed: anyone who can connect has full access.");
        server.run ();
    } catch (const std::exception& e) {
        std::fprintf (stderr, "Can not run on %s port %d: %s\n",
        options.address.c_str (), options.port, e.what ());
        return 1;
    }
    return 0;
}
