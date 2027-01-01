#include "file.h"
#include <cerrno>
#include <fcntl.h>
#include <sys/file.h>
#include <unistd.h>

namespace stanxx {

namespace {

[[noreturn]] void fail (const std::filesystem::path& path) {
    throw std::system_error (errno, std::generic_category (), path.string ());
}

} // namespace

File::File (const std::filesystem::path& path, Mode mode)
: _descriptor (::open (path.c_str (),
  O_CLOEXEC |
  (mode == Mode::Read ? O_RDONLY :
  mode == Mode::Write ? O_RDWR :
                        O_RDWR | O_CREAT | O_EXCL),
  0640)) {
    if (_descriptor < 0) {
        fail (path);
    }
}

File::~File () {
    ::close (_descriptor);
}

bool File::read (uint64_t offset, char* data, size_t size) const {
    while (size > 0) {
        const ssize_t count =
        ::pread (_descriptor, data, size, static_cast<off_t> (offset));
        if (count < 0 && errno == EINTR) {
            continue;
        }
        if (count <= 0) {
            errno = count == 0 ? EIO : errno;
            return false;
        }
        offset += count;
        data += count;
        size -= count;
    }
    return true;
}

bool File::write (uint64_t offset, std::string_view data) {
    while (!data.empty ()) {
        const ssize_t count = ::pwrite (
        _descriptor, data.data (), data.size (), static_cast<off_t> (offset));
        if (count < 0 && errno == EINTR) {
            continue;
        }
        if (count <= 0) {
            errno = count == 0 ? ENOSPC : errno;
            return false;
        }
        offset += count;
        data.remove_prefix (count);
    }
    return true;
}

bool File::truncate (uint64_t size) {
    return ::ftruncate (_descriptor, static_cast<off_t> (size)) == 0;
}

bool File::reserve (uint64_t start, uint64_t end) {
    while (::fallocate (_descriptor, FALLOC_FL_KEEP_SIZE,
           static_cast<off_t> (start), static_cast<off_t> (end - start)) != 0) {
        if (errno != EINTR) {
            // Not every file system can do it. Then only writing shows it.
            return errno == EOPNOTSUPP || errno == ENOSYS;
        }
    }
    return true;
}

bool File::sync () const {
    return ::fdatasync (_descriptor) == 0;
}

bool File::lock () {
    return ::flock (_descriptor, LOCK_EX | LOCK_NB) == 0;
}

Directory::Directory (const std::filesystem::path& path)
: _descriptor (::open (path.c_str (), O_RDONLY | O_DIRECTORY | O_CLOEXEC)) {
    if (_descriptor < 0) {
        fail (path);
    }
}

Directory::~Directory () {
    ::close (_descriptor);
}

void Directory::remove (const std::filesystem::path& name) const {
    ::unlinkat (_descriptor, name.c_str (), 0);
}

bool Directory::sync () const {
    return ::fsync (_descriptor) == 0;
}

std::optional<std::string> readFile (const std::filesystem::path& path) {
    std::error_code error;
    const auto size = std::filesystem::file_size (path, error);
    if (error) {
        return std::nullopt;
    }
    try {
        const File file (path, File::Mode::Read);
        std::string result (size, '\0');
        return file.read (0, result.data (), size) ?
        std::optional (std::move (result)) :
        std::nullopt;
    } catch (const std::system_error&) {
        return std::nullopt;
    }
}

bool replaceFile (const std::filesystem::path& path, std::string_view data) {
    auto temporary = path;
    temporary += ".tmp";
    // Left from a crash.
    std::error_code ignored;
    std::filesystem::remove (temporary, ignored);
    {
        File file (temporary, File::Mode::Create);
        if (!file.write (0, data) || !file.sync ()) {
            const int error = errno;
            std::filesystem::remove (temporary, ignored);
            errno = error;
            fail (path);
        }
    }
    std::filesystem::rename (temporary, path);
    return syncDirectory (path.parent_path ());
}

bool syncDirectory (const std::filesystem::path& path) {
    try {
        return Directory (path).sync ();
    } catch (const std::system_error& error) {
        errno = error.code ().value ();
        return false;
    }
}

std::string errorText (const std::error_code& error) {
    std::string text = error.message ();
    if (!text.empty () && text[0] >= 'A' && text[0] <= 'Z') {
        text[0] = static_cast<char> (text[0] - 'A' + 'a');
    }
    return text;
}

std::string lastError () {
    return errorText ({ errno, std::generic_category () });
}

} // namespace stanxx
