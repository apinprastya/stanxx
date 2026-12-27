#pragma once

#include <nlohmann/json.hpp>
#include <stdexcept>
#include <string>

namespace stanxx {

// What a JetStream request is refused with. The numbers and texts are those of
// nats-server, because clients look at them.
class JetStreamError : public std::runtime_error {
    public:
    // Like in HTTP.
    int status;
    int code;
    // Whether it counts as a failed request. Like in nats-server, a message
    // that is not there does not.
    bool isFailure = true;

    JetStreamError (int status, int code, const std::string& text)
    : std::runtime_error (text), status (status), code (code) {
    }

    static JetStreamError badRequest () {
        return { 400, 10003, "bad request" };
    }
    static JetStreamError invalidJson (const std::string& reason) {
        return { 400, 10025, "invalid JSON: " + reason };
    }
    static JetStreamError invalidConfig (const std::string& reason) {
        return { 500, 10052, reason };
    }
    static JetStreamError pedantic (const std::string& reason) {
        return { 400, 10157, "pedantic mode: " + reason };
    }
    static JetStreamError noMemory () {
        return { 500, 10028, "insufficient memory resources available" };
    }
    static JetStreamError noStorage () {
        return { 500, 10047, "insufficient storage resources available" };
    }
    static JetStreamError noSuchMessage (int status, int code, const std::string& text) {
        JetStreamError result (status, code, text);
        result.isFailure = false;
        return result;
    }
    static JetStreamError streamNotFound () {
        return { 404, 10059, "stream not found" };
    }

    friend void to_json (nlohmann::json& j, const JetStreamError& error) {
        j = { { "code", error.status }, { "err_code", error.code },
            { "description", error.what () } };
    }
};

} // namespace stanxx
