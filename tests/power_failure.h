#pragma once

#include "file.h"
#include <cerrno>
#include <filesystem>
#include <fstream>
#include <map>
#include <string>
#include <sys/stat.h>
#include <sys/syscall.h>
#include <unistd.h>
#include <vector>

// Only for one file of each program, because it replaces functions of the system.

// What a power failure can not take: files as they were at their last sync.
struct Disk {
    bool isWatching{};
    bool isBroken{};
    // New names of files that replace another are not safe.
    bool forgetsNames{};
    bool isReplacing{};
    std::map<ino_t, std::string> safe{};
};
inline Disk disk;


// Instead of the one of the system, for this whole program.
extern "C" int fdatasync (int descriptor) {
    disk.isReplacing =
    std::filesystem::read_symlink ("/proc/self/fd/" + std::to_string (descriptor))
    .extension () == ".tmp";
    if (disk.isBroken) {
        errno = EIO;
        return -1;
    }
    if (disk.isWatching) {
        struct stat file {};
        ::fstat (descriptor, &file);
        disk.safe[file.st_ino] =
        stanxx::readFile ("/proc/self/fd/" + std::to_string (descriptor)).value_or ("");
    }
    return static_cast<int> (::syscall (SYS_fdatasync, descriptor));
}
extern "C" int fsync (int descriptor) {
    if (disk.forgetsNames && disk.isReplacing) {
        errno = EIO;
        return -1;
    }
    return static_cast<int> (::syscall (SYS_fsync, descriptor));
}

struct WatchedDisk {
    WatchedDisk () {
        disk = { .isWatching = true };
    }
    ~WatchedDisk () {
        disk = {};
    }
    // What is left after a power failure. Deleting and renaming files is safe
    // at once, which is the worst case.
    static void copy (const std::vector<std::filesystem::path>& files,
    const std::filesystem::path& target) {
        for (const auto& path : files) {
            struct stat file {};
            ::stat (path.c_str (), &file);
            // The number can be from another file, which is deleted by now.
            const std::string& safe = disk.safe[file.st_ino];
            std::ofstream (target / path.filename (), std::ios::binary)
            << (stanxx::readFile (path)->starts_with (safe) ? safe : "");
        }
    }
};
