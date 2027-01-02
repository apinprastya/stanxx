#include "certificates.h"
#include "program.h"
#include <asio.hpp>
#include <csignal>
#include <filesystem>
#include <fstream>
#include <gtest/gtest.h>
#include <nlohmann/json.hpp>
#include <sstream>
#include <thread>
#include <unistd.h>

using namespace stanxx;

namespace {

int run (std::vector<const char*> arguments) {
    arguments.insert (arguments.begin (), "/some/where/my-server");
    return runProgram (arguments, [] (const char*) { return nullptr; });
}

std::string readFile (const std::filesystem::path& path) {
    std::ostringstream text;
    text << std::ifstream (path).rdbuf ();
    return text.str ();
}

class Program : public ::testing::Test {
    protected:
    const std::filesystem::path directory = std::filesystem::temp_directory_path () /
    ("stanxx_program_" + std::to_string (::getpid ()));

    void SetUp () override {
        std::filesystem::create_directories (directory);
    }
    void TearDown () override {
        std::filesystem::remove_all (directory);
    }

    std::string file (const std::string& name) const {
        return (directory / name).string ();
    }
};

} // namespace

TEST_F (Program, OnlyInformation) {
    ::testing::internal::CaptureStdout ();
    EXPECT_EQ (run ({ "--help" }), 0);
    EXPECT_TRUE (
    ::testing::internal::GetCapturedStdout ().starts_with ("usage: "));
    ::testing::internal::CaptureStdout ();
    EXPECT_EQ (run ({ "-v" }), 0);
    EXPECT_TRUE (
    ::testing::internal::GetCapturedStdout ().starts_with ("stanxx-server v"));
}

TEST_F (Program, ChecksTheConfiguration) {
    std::ofstream (file ("good.conf")) << "port: 1";
    std::ofstream (file ("bad.conf")) << "port: x";
    ::testing::internal::CaptureStdout ();
    EXPECT_EQ (run ({ "-t", "-c", file ("good.conf").c_str () }), 0);
    EXPECT_EQ (::testing::internal::GetCapturedStdout (),
    "my-server: configuration file " + file ("good.conf") + " is valid\n");
    EXPECT_EQ (run ({ "-t", "-c", file ("bad.conf").c_str () }), 2);
}

TEST_F (Program, ReportsWhatItCanNotUse) {
    EXPECT_EQ (run ({ "--bogus" }), 2);
    EXPECT_EQ (run ({ "-a", "192.0.2.1" }), 1);
    EXPECT_EQ (run ({ "-a", "127.0.0.1", "-p", "-1", "-P", "/no/such/directory/pid" }), 1);
}

TEST_F (Program, TheUrlTellsThatTlsIsRequired) {
    const Certificates certificates;
    const std::string log = file ("log"), ports = directory.string (),
                      certificate = certificates.certificate ("server"),
                      key         = certificates.key ("server");
    std::thread thread ([&] {
        run ({ "-a", "127.0.0.1", "-p", "-1", "-l", log.c_str (), "--ports_file_dir",
        ports.c_str (), "--tlscert", certificate.c_str (), "--tlskey", key.c_str () });
    });
    for (int i = 0;
         i < 500 && readFile (log).find ("Server is ready") == std::string::npos; i++) {
        std::this_thread::sleep_for (std::chrono::milliseconds (10));
    }
    const auto portsFile =
    directory / ("my-server_" + std::to_string (::getpid ()) + ".ports");
    const std::string text = readFile (portsFile);
    ::kill (::getpid (), SIGTERM);
    thread.join ();
    EXPECT_NE (text.find ("tls://127.0.0.1:"), std::string::npos) << text;
    EXPECT_NE (readFile (log).find ("TLS required"), std::string::npos);
}

TEST_F (Program, TellsTheAddressForWebSocket) {
    const std::string log = file ("log"), ports = directory.string (),
                      config = file ("ws.conf");
    std::ofstream (config)
    << "listen: \"127.0.0.1:-1\"\n"
       "authorization { users: [{ user: a, password: b }] }\n"
       "websocket { listen: \"127.0.0.1:-1\", no_tls: true, no_auth_user: a }";
    std::thread thread ([&] {
        run ({ "-c", config.c_str (), "-l", log.c_str (), "--ports_file_dir",
        ports.c_str () });
    });
    for (int i = 0;
         i < 500 && readFile (log).find ("Server is ready") == std::string::npos; i++) {
        std::this_thread::sleep_for (std::chrono::milliseconds (10));
    }
    const std::string text =
    readFile (directory / ("my-server_" + std::to_string (::getpid ()) + ".ports"));
    ::kill (::getpid (), SIGTERM);
    thread.join ();
    EXPECT_NE (text.find ("\"websocket\":[\"ws://127.0.0.1:"), std::string::npos) << text;
    EXPECT_NE (
    readFile (log).find ("Listening for websocket clients on ws://127.0.0.1:"),
    std::string::npos);
    EXPECT_NE (readFile (log).find ("websocket clients are the user \"a\""),
    std::string::npos);
}

TEST_F (Program, RunsUntilTheSignal) {
    const std::string log = file ("log"), pid = file ("pid"), ports = directory.string ();
    int result = -1;
    std::thread thread ([&] {
        result = run ({ "-a", "0.0.0.0", "-p", "-1", "-l", log.c_str (), "-P",
        pid.c_str (), "--ports_file_dir", ports.c_str (), "-m", "-1", "--threads", "2" });
    });
    // The server is ready when the log says so.
    for (int i = 0;
         i < 500 && readFile (log).find ("Server is ready") == std::string::npos; i++) {
        std::this_thread::sleep_for (std::chrono::milliseconds (10));
    }
    const std::string id = std::to_string (::getpid ());
    EXPECT_EQ (readFile (pid), id);
    const auto portsFile = directory / ("my-server_" + id + ".ports");
    const std::string url = nlohmann::json::parse (readFile (portsFile))["nats"][0];
    ASSERT_TRUE (url.starts_with ("nats://127.0.0.1:")) << url;

    const std::string monitoring =
    nlohmann::json::parse (readFile (portsFile))["monitoring"][0];
    EXPECT_TRUE (monitoring.starts_with ("http://127.0.0.1:")) << monitoring;

    asio::io_context ioContext;
    asio::ip::tcp::socket socket (ioContext);
    socket.connect ({ asio::ip::address_v4::loopback (),
    static_cast<uint16_t> (std::stoi (url.substr (17))) });
    std::string info (5, ' ');
    asio::read (socket, asio::buffer (info));
    EXPECT_EQ (info, "INFO ");

    ::kill (::getpid (), SIGTERM);
    thread.join ();
    EXPECT_EQ (result, 0);
    EXPECT_FALSE (std::filesystem::exists (pid));
    EXPECT_FALSE (std::filesystem::exists (portsFile));
    const std::string text = readFile (log);
    EXPECT_NE (text.find ("Monitoring is on http://0.0.0.0:"), std::string::npos);
    EXPECT_NE (text.find ("No login needed"), std::string::npos);
    EXPECT_NE (text.find ("Server stopped"), std::string::npos);
}
