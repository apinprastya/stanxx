#pragma once

#include <cstdlib>
#include <filesystem>
#include <string>

// A new directory, which is deleted with this object.
class TemporaryDirectory {
    public:
    TemporaryDirectory () {
        std::string name = std::filesystem::temp_directory_path () / "stanxx-test-XXXXXX";
        path = ::mkdtemp (name.data ());
    }
    ~TemporaryDirectory () {
        std::error_code ignored;
        std::filesystem::remove_all (path, ignored);
    }
    TemporaryDirectory (const TemporaryDirectory&)            = delete;
    TemporaryDirectory& operator= (const TemporaryDirectory&) = delete;

    std::filesystem::path path;
};
