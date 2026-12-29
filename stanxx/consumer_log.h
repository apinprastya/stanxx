#pragma once

#include "consumer_state.h"
#include "file.h"
#include "message_log.h"
#include <atomic>
#include <cstdint>
#include <filesystem>
#include <memory>
#include <span>
#include <string>
#include <string_view>
#include <vector>

namespace stanxx {

// The consumers of one stream in the files of its directory. A file starts with
// the state of all of them, and then has only what changes. When that is a lot,
// a new file starts, and the old one stays until the new one is safe.
class ConsumerLog {
    public:
    struct Settings {
        std::filesystem::path directory;
        // For the checksums. Another one for every stream.
        uint64_t seed{};
        Background background;
    };

    // Collects what goes to the file at once.
    class Records {
        public:
        // All about a consumer, also when it is there already.
        void addConsumer (const SavedConsumer& consumer);
        void addChanges (uint64_t id,
        const ConsumerState& positions,
        std::span<const MessageChange> changes);
        void addRemoval (uint64_t id);
        // The stream can have messages that nobody needs. That is true until
        // the next file starts.
        void addUnchecked ();

        bool empty () const {
            return _data.empty ();
        }
        void clear () {
            _data.clear ();
        }

        private:
        friend class ConsumerLog;
        // Without the checksums, because they depend on the file.
        std::string _data;

        void add (char kind, std::string_view content);
    };

    // What the files say.
    struct Content {
        // Whether there are any files.
        bool exists{};
        std::vector<SavedConsumer> consumers{};
        // Messages that a consumer did not need any more, maybe before others
        // did. They can still be in the stream, when it had no time to remove
        // them.
        std::vector<uint64_t> released{};
        // Consumers were removed or got other settings.
        bool hasOtherConsumers{};
        // See addUnchecked ().
        bool isUnchecked{};
        // Not from files, but it must get there.
        bool isFromBackup{};
        // Something is missing, maybe whole consumers.
        bool isDamaged{};
    };

    explicit ConsumerLog (Settings settings);
    ~ConsumerLog ();
    ConsumerLog (const ConsumerLog&)            = delete;
    ConsumerLog& operator= (const ConsumerLog&) = delete;

    // Throws std::exception when it can not be read. A start () must follow,
    // but only when there are any files.
    Content load ();

    // Starts a new file with all consumers. With `sync`, only that one is left
    // afterwards, whatever happens. When it fails, everything is as before.
    [[nodiscard]] bool start (const Records& consumers, bool sync);
    // With `sync`, waits until it is safe against power failures. When it
    // fails, the next one must be start ().
    [[nodiscard]] bool append (const Records& records, bool sync);
    bool isStarted () const {
        return _file != nullptr;
    }
    // Whether it is time for a new file.
    bool isLarge () const;

    // Starts to make everything safe against power failures.
    void startSync ();

    // Why something did not work.
    const std::string& error () const {
        return _error;
    }

    // The files are in another place now.
    void setDirectory (std::filesystem::path directory) {
        _settings.directory = std::move (directory);
    }
    // The directory was deleted, so there is nothing left to do.
    void abandon () {
        _file.reset ();
    }

    private:
    Settings _settings;
    // Of the current file, or of the last one that was there.
    uint32_t _number{};
    std::shared_ptr<File> _file;
    uint64_t _size{};
    // How much of it is the state at the start.
    uint64_t _startSize{};
    bool _needsSync{};
    // Whether the current file stays in the directory after a power failure.
    std::shared_ptr<std::atomic<bool>> _isPlaced;
    bool _hasFailed{};
    std::string _error;

    std::filesystem::path pathOf (uint32_t number) const;
    std::string encode (const Records& records, uint32_t number) const;
    // False when it does not have the state at the start.
    bool read (std::string_view file, uint32_t number, Content& content) const;
    bool finishSync ();
    // For the current `errno`.
    void report (const char* what);
};

} // namespace stanxx
