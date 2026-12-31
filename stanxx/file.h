#pragma once

#include <cstddef>
#include <cstdint>
#include <filesystem>
#include <optional>
#include <string>
#include <string_view>
#include <system_error>

namespace stanxx {

// A file for reading and writing at any place. Errors stay in `errno`.
class File {
    public:
    enum class Mode { Read, Write, Create };

    // Throws std::system_error. Create fails when the file exists.
    File (const std::filesystem::path& path, Mode mode);
    ~File ();
    File (const File&)            = delete;
    File& operator= (const File&) = delete;

    // All of it, or false.
    [[nodiscard]] bool read (uint64_t offset, char* data, size_t size) const;
    [[nodiscard]] bool write (uint64_t offset, std::string_view data);
    [[nodiscard]] bool truncate (uint64_t size);
    // Makes sure that writing up to `end` finds room. The size stays the same.
    [[nodiscard]] bool reserve (uint64_t start, uint64_t end);
    // Survives a power failure afterwards.
    [[nodiscard]] bool sync () const;

    // So that no other program uses it at the same time. Ends with this object.
    [[nodiscard]] bool lock ();

    private:
    int _descriptor;
};

// Stays the same directory when it gets another name, also when there is a new
// one with the old name by then.
class Directory {
    public:
    // Throws std::system_error.
    explicit Directory (const std::filesystem::path& path);
    ~Directory ();
    Directory (const Directory&)            = delete;
    Directory& operator= (const Directory&) = delete;

    // Removes a file, if it is there.
    void remove (const std::filesystem::path& name) const;
    // Like syncDirectory ().
    [[nodiscard]] bool sync () const;

    private:
    int _descriptor;
};

// Null when it can not be read.
std::optional<std::string> readFile (const std::filesystem::path& path);

// Replaces the file, so that there is always either the old or the new one,
// also after a power failure. Throws std::system_error when it is still the old
// one. False when it is the new one, but a power failure could still undo that.
bool replaceFile (const std::filesystem::path& path, std::string_view data);

// New, renamed and removed files survive a power failure only after this.
bool syncDirectory (const std::filesystem::path& path);

// Such as "no space left on device", like in Go.
std::string errorText (const std::error_code& error);
// The same for the current `errno`.
std::string lastError ();

} // namespace stanxx
