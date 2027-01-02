#pragma once

#include "buffer.h"
#include "file.h"
#include "log_format.h"
#include <atomic>
#include <cstdint>
#include <filesystem>
#include <functional>
#include <map>
#include <memory>
#include <mutex>
#include <optional>
#include <set>
#include <string>
#include <utility>
#include <vector>

namespace stanxx {

// Runs slow work on another thread, one after the other.
using Background = std::function<void (std::function<void ()>)>;

// The messages of one stream in the files of a directory. New ones go to the
// end of the last file. MessageStore knows which messages there are, and this
// makes sure that they are still there after a restart.
class MessageLog {
    public:
    struct Settings {
        std::filesystem::path directory;
        // See LogHeader::encode ().
        uint64_t seed{};
        // Then a new file starts.
        uint64_t fileSize = 32 * 1024 * 1024;
        // Before every confirmation, instead of from time to time.
        bool syncAlways{};
        Background background;
    };

    struct Place {
        uint32_t file;
        uint32_t offset;
    };

    struct State {
        uint64_t firstSequence;
        uint64_t nextSequence;
        std::optional<Timestamp> lastTime;
    };

    // What MessageStore has to offer.
    class Index {
        public:
        virtual ~Index () = default;
        // While loading, in the order of the sequence numbers.
        virtual void
        load (const LogMessage& message, const LogEntry& entry, Place place) = 0;
        // Where it was, or null when there is no such message.
        virtual std::optional<Place> unload (uint64_t sequence)        = 0;
        virtual void finishLoading (const State& state)                = 0;
        virtual std::optional<Place> placeOf (uint64_t sequence) const = 0;
        // Pairs of a sequence number and the offset in this file, in order.
        virtual void move (uint32_t file,
        const std::vector<std::pair<uint64_t, uint32_t>>& offsets) = 0;
        virtual State logState () const                            = 0;
    };

    // Does nothing until load ().
    MessageLog (Settings settings, Index& index);
    ~MessageLog ();
    MessageLog (const MessageLog&)            = delete;
    MessageLog& operator= (const MessageLog&) = delete;

    // Reads all files. When there are none, starts the first one, for a stream
    // at Index::logState (). Throws std::system_error.
    void load ();

    // Before adding messages of about this size. False when there is no space.
    // Then nothing has changed.
    [[nodiscard]] bool prepare (uint64_t size);

    // These only collect. The message is not safe until flush ().
    Place add (const LogMessage& message);
    void remove (uint64_t sequence, Place place, uint32_t size);
    // This number was used, but not for a message.
    void skip (uint64_t sequence) {
        _skipped = sequence;
    }
    // Remembers a value under this name, together with the messages until now.
    // An empty one is the same as none.
    void note (const std::string& name, std::string value) {
        _newNotes.insert_or_assign (name, std::move (value));
    }
    // What the files know. Only messages after the last one that the notes know
    // about can say something newer.
    const Notes& notes () const {
        return _notes;
    }
    uint64_t notesUntil () const {
        return _notesUntil;
    }
    // Comes before remove (), when that is because of a newer message. They
    // must not get lost together when the power fails.
    void willReplace (Place place) {
        _files.at (place.file).hasGaps = true;
    }

    // All that is collected from here until flush () belongs together: when the
    // server or the power fails, none of it is there, or all. Must come right
    // after a flush.
    void startBatch ();

    // Writes everything collected. When that fails, the messages since the last
    // time are lost, and the owner must remove them and call forget ().
    [[nodiscard]] bool flush ();
    void forget (uint64_t fromSequence);
    // After that, for older messages that are not removed after all.
    struct Restored {
        uint64_t sequence;
        Place place;
        uint32_t size;
    };
    void restore (std::vector<Restored> messages);

    // Overwrites the content of a message, after its removal is flushed. False
    // when that fails.
    [[nodiscard]] bool wipe (uint64_t sequence, Place place, uint32_t size);

    // For files that start from now on.
    void setFileSize (uint64_t size) {
        _settings.fileSize = size;
    }

    // Removes all messages, for a stream that goes on at logState ().
    void clear ();

    // The views are valid until the next call. Null when it can not be read.
    std::optional<LogMessage> read (Place place, uint32_t size);

    // Starts to make everything safe against power failures.
    void startSync ();
    // Waits for that. False when it does not work. Must come before something
    // old is destroyed that newer records replace, also in finished files.
    bool syncNow ();
    // The same for everything until now, to run it later on any thread. Also
    // false when some removals could not be written.
    std::function<bool ()> syncLater ();

    // Writes logState () into the files, also when no message shows it. False
    // when that fails.
    [[nodiscard]] bool saveState ();

    // The files are in another place now. Everything must be synced.
    void setDirectory (std::filesystem::path directory) {
        _settings.directory = std::move (directory);
    }

    // Why something did not work.
    const std::string& error () const {
        return _error;
    }

    // The directory was deleted, so there is nothing left to do.
    void abandon () {
        _current.reset ();
    }

    private:
    struct LogFile {
        // With the header, but not what is only collected.
        uint64_t size{};
        // Of the first message, or 0. Also when that is removed.
        uint64_t firstSequence{};
        // How many messages are left, and their size.
        uint64_t messages{};
        uint64_t messageBytes{};
        // Which older files have messages that are only gone because of records
        // in this one, and how many.
        std::map<uint32_t, uint64_t> removals{};
        // Single messages were removed, maybe because newer ones replace them.
        bool hasGaps{};
        // Making it smaller does not work.
        bool keep{};
        // See writeSettled ().
        uint64_t settled{};

        uint64_t usedBytes () const;
    };
    struct Removed {
        uint64_t sequence;
        uint32_t file;
    };

    // Makes what is in a file now safe, on whichever thread comes first.
    class Sync {
        public:
        Sync (uint32_t number, std::shared_ptr<File> file, std::filesystem::path directory);
        // Waits when it is running already. When it has failed, it stays so:
        // the system says that only once, and the data can be lost.
        bool finish ();
        bool isDone () const {
            return _isDone;
        }
        const std::string& error () const {
            return _error;
        }

        const uint32_t number;

        private:
        const std::shared_ptr<File> _file;
        const std::filesystem::path _directory;
        std::mutex _mutex;
        std::atomic<bool> _isDone{};
        // Why it failed.
        std::string _error;
    };

    Settings _settings;
    Index& _index;
    // The last one is for writing, and all others are finished.
    std::map<uint32_t, LogFile> _files;
    std::shared_ptr<File> _current;
    // Reserved up to here.
    uint64_t _reserved{};
    bool _needsTruncate{};
    // The current file has something that is in none of _syncs.
    bool _needsSync{};
    // Those that may not be done yet.
    std::vector<std::shared_ptr<Sync>> _syncs;
    bool _hasFailed{};
    std::string _error;
    // While loading.
    uint64_t _lastLoaded{};
    std::optional<uint32_t> _notesFrom;
    uint64_t _notesUntil{};

    Buffer _collected;
    // Where a batch starts in there.
    std::optional<size_t> _batch;
    std::vector<Removed> _removed;
    // The last one that the files do not know, or 0.
    uint64_t _skipped{};
    // What the files know.
    uint64_t _writtenFirst{};
    Notes _notes;
    Notes _newNotes;
    // About how much of the current file are the notes at its start.
    uint64_t _startSize{};
    // Finished files that changed, so maybe they can go.
    std::set<uint32_t> _changed;

    // A finished file that is open for reading.
    std::optional<std::pair<uint32_t, File>> _reading;
    std::string _readBuffer;

    std::filesystem::path pathOf (uint32_t number, const char* extension) const;
    void loadFile (uint32_t number, bool isLast, State& state);
    void loadNotes ();
    bool takeNotes (uint32_t number, const LogContent& content);
    // Throws std::system_error.
    void startFile (uint32_t number);
    void finishFile ();
    void deleteFile (uint32_t number);
    // Only once the file is safe, because the next start relies on that.
    void makeIndex (uint32_t number) const;
    // Deletes files without messages, and makes others smaller.
    void cleanUp ();
    // The same as syncNow (), maybe only for one file.
    bool finishSyncs (std::optional<uint32_t> only);
    void collectSync ();
    bool rewrite (uint32_t number);
    // So that changing this message can not damage its batch.
    bool settle (Place place);
    // Which older file had this message, as far as that still matters.
    std::optional<uint32_t> removedFrom (uint64_t sequence, uint32_t number) const;
    void forgetRemovals (uint32_t number);
    bool isAlive (const LogEntry& entry, uint32_t number) const;
    // For the current `errno`.
    void report (const char* what);
};

} // namespace stanxx
