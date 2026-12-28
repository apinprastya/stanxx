#pragma once

#include "running_server.h"
#include <atomic>
#include <chrono>
#include <iterator>
#include <nlohmann/json.hpp>
#include <sstream>

using nlohmann::json;

inline constexpr const char* OPTIONS =
R"({"verbose":false,"headers":true,"no_responders":true,"name":"me"})";

struct Reply {
    std::string subject;
    std::string headers;
    std::string data;
    std::string reply;

    json body () const {
        return json::parse (data);
    }
};

class JetStreamClient {
    public:
    TestSocket socket;

    explicit JetStreamClient (uint16_t port, const std::string& options = OPTIONS)
    : socket (port, options) {
        // Every client has its own answers.
        static std::atomic<int> count{};
        _answers = "answer" + std::to_string (count++) + ".1";
        socket.send ("SUB " + _answers + " 1\r\n");
        socket.sync ();
    }

    Reply read () {
        std::istringstream line (socket.readLine ());
        std::vector<std::string> words{ std::istream_iterator<std::string> (line), {} };
        if (words.size () < 4) {
            ADD_FAILURE () << "no message";
            return {};
        }
        const size_t size = std::stoul (words.back ());
        const size_t headers =
        words[0] == "HMSG" ? std::stoul (words[words.size () - 2]) : 0;
        const std::string all = socket.read (size + 2).substr (0, size);
        // MSG <subject> <id> [reply] [size of headers] <size>
        const bool hasReply = words.size () == (words[0] == "HMSG" ? 6 : 5);
        return { words[1], all.substr (0, headers), all.substr (headers),
            hasReply ? words[3] : "" };
    }
    void publish (const std::string& subject, const std::string& data) {
        publish (subject, data, _answers);
    }
    void publish (const std::string& subject, const std::string& data, const std::string& reply) {
        socket.send ("PUB " + subject + " " + reply + " " +
        std::to_string (data.size ()) + "\r\n" + data + "\r\n");
    }
    // Several commands at once. Each @ becomes the subject for answers.
    void sendAll (std::string commands) {
        for (size_t at; (at = commands.find ('@')) != std::string::npos;) {
            commands.replace (at, 1, _answers);
        }
        socket.send (commands);
    }
    Reply request (const std::string& subject, const std::string& data = "") {
        publish (subject, data);
        return read ();
    }
    Reply request (const std::string& subject, const std::string& header, const std::string& data) {
        const std::string headers = "NATS/1.0\r\n" + header + "\r\n\r\n";
        socket.send ("HPUB " + subject + " " + _answers + " " +
        std::to_string (headers.size ()) + " " +
        std::to_string (headers.size () + data.size ()) + "\r\n" + headers + data + "\r\n");
        return read ();
    }
    json api (const std::string& subject, const json& body = nullptr) {
        return request ("$JS.API." + subject, body.is_null () ? "" : body.dump ())
        .body ();
    }
    json create (const std::string& name,
    const json& subjects,
    const json& changes = json::object ()) {
        json body{ { "name", name }, { "storage", "memory" }, { "subjects", subjects } };
        body.update (changes);
        return api ("STREAM.CREATE." + name, body);
    }
    json update (const std::string& name,
    const json& subjects,
    const json& changes = json::object ()) {
        json body{ { "name", name }, { "storage", "memory" }, { "subjects", subjects } };
        body.update (changes);
        return api ("STREAM.UPDATE." + name, body);
    }
    // Waits, because what others did can take a moment.
    json waitForState (const std::string& name, const char* key, const json& value) {
        json state;
        for (int i = 0; i < 500; i++) {
            state = api ("STREAM.INFO." + name)["state"];
            if (state[key] == value) {
                break;
            }
            std::this_thread::sleep_for (std::chrono::milliseconds (10));
        }
        EXPECT_EQ (state[key], value);
        return state;
    }

    private:
    std::string _answers;
};

struct JetStreamServer : RunningServer {
    explicit JetStreamServer (JetStreamSettings settings = {},
    std::vector<AccountSettings> accounts                = {},
    Credentials credentials                              = {})
    : RunningServer ({}, 4, std::move (credentials), "me", {}, std::move (accounts), settings) {
    }
};

inline int errorCode (const json& response) {
    return response.contains ("error") ? response["error"]["err_code"].get<int> () : 0;
}

inline Credentials twoUsers () {
    Credentials result;
    result.users["a"] = { .password = "p", .account = "A" };
    result.users["b"] = { .password = "p", .account = "B" };
    return result;
}

inline std::string loginAs (const std::string& user) {
    return R"({"verbose":false,"headers":true,"no_responders":true,"pass":"p","user":")" +
    user + "\"}";
}
