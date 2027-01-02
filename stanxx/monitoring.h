#pragma once

#include "account.h"
#include "tls.h"
#include <chrono>
#include <cstddef>
#include <cstdint>
#include <memory>
#include <optional>
#include <string>

namespace stanxx {

// Where the pages with numbers about the server are.
struct HttpSettings {
    std::string address = "0.0.0.0";
    // 0 picks a free one.
    uint16_t port{};
    // Null for plain HTTP.
    std::shared_ptr<const TlsContext> tls{};
    // In front of all paths. Empty, or "/" and a name.
    std::string basePath{};
    // For a whole request, and between two of them.
    std::chrono::milliseconds timeout{ std::chrono::seconds (10) };
    // More have to wait.
    size_t maxConnections = 100;
};

// How others can watch the server.
struct MonitoringSettings {
    // Its users hear about all that happens.
    std::string systemAccount{ Accounts::SYSTEM };
    // Nothing when there are no pages.
    std::optional<HttpSettings> http{};
    // How many of those that were closed are remembered.
    size_t maxClosed = 10000;
    // Of numbers that are sent without being asked for, and of the events about
    // the connections of an account.
    std::chrono::milliseconds statsInterval{ std::chrono::seconds (10) };
    std::chrono::milliseconds accountInterval{ std::chrono::seconds (30) };
};

} // namespace stanxx
