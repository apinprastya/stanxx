#include "message_log.h"
#include <algorithm>
#include <charconv>
#include <fmt/format.h>
#include <iterator>
#include <random>
#include <ranges>
#include <span>
#include <spdlog/spdlog.h>
#include <system_error>

namespace stanxx {

namespace {

constexpr const char* LOG       = "log";
constexpr const char* INDEX     = "index";
constexpr uint64_t MIN_RESERVED = 64 * 1024;
constexpr uint64_t MAX_RESERVED = 4 * 1024 * 1024;

uint64_t randomNumber () {
    std::random_device random;
    return uint64_t{ random () } << 32 | random ();
}

// Null when it is not the name of a log file.
std::optional<uint32_t> numberOf (const std::filesystem::path& path) {
    const std::string name = path.stem ().string ();
    uint32_t result{};
    const auto [stop, error] =
    std::from_chars (name.data (), name.data () + name.size (), result);
    return path.extension () == std::string (".") + LOG &&
    error == std::errc () && stop == name.data () + name.size () ?
    std::optional (result) :
    std::nullopt;
}

} // namespace

uint64_t MessageLog::LogFile::usedBytes () const {
    uint64_t result = LogHeader::SIZE + messageBytes;
    for (const auto& [file, count] : removals) {
        result += count * sizeof (uint64_t);
    }
    return result;
}

MessageLog::MessageLog (Settings settings, Index& index)
: _settings (std::move (settings)), _index (index) {
}

MessageLog::~MessageLog () {
    if (_current) {
        // Gives back what was reserved.
        std::ignore = _current->truncate (_files.rbegin ()->second.size);
        startSync ();
    }
}

std::filesystem::path MessageLog::pathOf (uint32_t number, const char* extension) const {
    return _settings.directory / fmt::format ("{:010}.{}", number, extension);
}

// Not for every message again as long as nothing changes.
void MessageLog::report (const char* what) {
    _error = lastError ();
    if (!std::exchange (_hasFailed, true)) {
        spdlog::error ("{} in {}: {}", what, _settings.directory.string (), _error);
    }
}

void MessageLog::load () {
    std::set<uint32_t> numbers;
    std::vector<std::filesystem::path> others;
    for (const auto& entry : std::filesystem::directory_iterator (_settings.directory)) {
        if (const auto number = numberOf (entry.path ())) {
            numbers.insert (*number);
        } else {
            others.push_back (entry.path ());
        }
    }
    // Left from a crash.
    for (const auto& path : others) {
        auto log = path;
        log.replace_extension (LOG);
        if (path.extension () == ".tmp" ||
        (path.extension () == std::string (".") + INDEX &&
        !numbers.contains (numberOf (log).value_or (0)))) {
            std::filesystem::remove (path);
        }
    }

    // The settings of the stream could say something else by now.
    State state = numbers.empty () ? _index.logState () : State{ 0, 1, {} };
    for (const uint32_t number : numbers) {
        loadFile (number, number == *numbers.rbegin (), state);
    }
    _index.finishLoading (state);
    loadNotes ();
    // Everything it has removed is already known.
    _removed.clear ();
    _writtenFirst = std::max<uint64_t> (1, state.firstSequence);
    if (_files.empty ()) {
        startFile (numbers.empty () ? 1 : *numbers.rbegin () + 1);
        return;
    }
    const auto& [number, last] = *_files.rbegin ();
    _changed.erase (number);
    _current = std::make_shared<File> (pathOf (number, LOG), File::Mode::Write);
    // Cuts off what a crash has left.
    if (!_current->truncate (last.size)) {
        throw std::system_error (
        errno, std::generic_category (), pathOf (number, LOG).string ());
    }
    _reserved  = last.size;
    _needsSync = true;
    if (!_notes.empty () && _notesFrom != number) {
        // The last file would not have all of them.
        try {
            startFile (number + 1);
        } catch (const std::system_error& error) {
            spdlog::error ("can not start a file in {}: {}",
            _settings.directory.string (), error.what ());
        }
    }
    cleanUp ();
}

// The last file has all of them, unless it was just being started when the
// power failed.
void MessageLog::loadNotes () {
    for (const auto& [number, file] : _files | std::views::reverse) {
        if (_notesFrom == number) {
            break;
        }
        const auto data = readFile (pathOf (number, LOG));
        if (data && takeNotes (number, readLog (*data, _settings.seed))) {
            break;
        }
    }
    std::erase_if (_notes, [] (const auto& note) { return note.second.empty (); });
    for (const auto& [name, value] : _notes) {
        _startSize += name.size () + value.size ();
    }
}

bool MessageLog::takeNotes (uint32_t number, const LogContent& content) {
    if (!content.header || !content.notes) {
        return false;
    }
    _notes      = *content.notes;
    _notesUntil = content.notesUntil;
    _notesFrom  = number;
    return true;
}

void MessageLog::loadFile (uint32_t number, bool isLast, State& state) {
    const auto path = pathOf (number, LOG);
    std::optional<LogContent> content;
    if (!isLast) {
        std::string start (LogHeader::SIZE, '\0');
        const auto index = readFile (pathOf (number, INDEX));
        content = index ? decodeIndex (*index, _settings.seed) : std::nullopt;
        // Only when it was made from exactly this file.
        const File file (path, File::Mode::Read);
        const auto header = file.read (0, start.data (), start.size ()) ?
        LogHeader::decode (start, _settings.seed) :
        std::nullopt;
        if (content &&
        (!header || !content->header || header->id != content->header->id ||
        content->size != std::filesystem::file_size (path))) {
            content.reset ();
        }
    }
    if (!isLast && !content) {
        // Without an index, the last server was maybe killed before it could sync
        // the file. Comes first, because makeIndex () has to know when it fails.
        const auto sync = std::make_shared<Sync> (number,
        std::make_shared<File> (path, File::Mode::Read), _settings.directory);
        if (!sync->finish ()) {
            _syncs.push_back (sync);
        }
    }
    if (!content) {
        const auto data = readFile (path);
        if (!data) {
            throw std::system_error (errno, std::generic_category (), path.string ());
        }
        content = readLog (*data, _settings.seed);
        // One that was just being started is as good as none.
        if (isLast && !content->header && content->size <= LogHeader::SIZE) {
            std::filesystem::remove (path);
            return;
        }
        if (!content->header || content->damaged > 0 ||
        (!isLast && content->end < content->size)) {
            spdlog::error ("{} is damaged, {} bytes are lost", path.string (),
            content->damaged + content->size - content->end);
        } else if (isLast && content->end < content->size) {
            spdlog::warn ("{} ends with an unfinished write of {} bytes",
            path.string (), content->size - content->end);
        } else if (!isLast) {
            makeIndex (number);
        }
    }

    takeNotes (number, *content);
    LogFile& file = _files[number];
    // Nobody knows any more whether newer messages have replaced some.
    file.hasGaps = true;
    // Later writes must not leave a part of something old behind them.
    file.size = isLast ? content->end : content->size;
    if (const auto& header = content->header) {
        state.firstSequence = std::max (state.firstSequence, header->firstSequence);
        state.nextSequence = std::max (state.nextSequence, header->nextSequence);
        state.lastTime = header->lastTime ? header->lastTime : state.lastTime;
    }
    for (const auto& entry : content->entries) {
        if (entry.kind == LogEntry::Kind::First) {
            state.firstSequence = std::max (state.firstSequence, entry.sequence);
            state.nextSequence = std::max (state.nextSequence, entry.sequence);
        } else if (entry.kind == LogEntry::Kind::Removed) {
            // Maybe it was only skipped.
            state.nextSequence = std::max (state.nextSequence, entry.sequence + 1);
            if (const auto place = _index.unload (entry.sequence)) {
                _files.at (place->file).hasGaps = true;
                if (place->file != number) {
                    file.removals[place->file]++;
                }
            }
        } else if (entry.sequence > _lastLoaded) {
            _lastLoaded = entry.sequence;
            file.firstSequence = file.firstSequence == 0 ? entry.sequence : file.firstSequence;
            file.messages++;
            file.messageBytes += entry.size;
            _index.load (
            { entry.sequence, entry.time, content->subjects[entry.subject], "", "" },
            entry, { number, entry.offset });
            state.nextSequence = std::max (state.nextSequence, entry.sequence + 1);
            state.lastTime = entry.time;
        }
    }
    _removed.clear ();
    if (!isLast) {
        _changed.insert (number);
    }
}

void MessageLog::startFile (uint32_t number) {
    const State state = _index.logState ();
    const auto path   = pathOf (number, LOG);
    auto file         = std::make_shared<File> (path, File::Mode::Create);
    const LogHeader header{ randomNumber (), state.firstSequence,
        state.nextSequence, state.lastTime, !_notes.empty () };
    Buffer start (header.encode (_settings.seed));
    if (!_notes.empty ()) {
        writeNotes (start, _settings.seed,
        std::max<uint64_t> (1, state.firstSequence), _notes);
    }
    _startSize              = start.size ();
    const uint64_t reserved = std::max<uint64_t> (MIN_RESERVED, start.size ());
    const bool isDone = file->reserve (0, reserved) && file->write (0, start.view ()) &&
    (!_settings.syncAlways || (file->sync () && syncDirectory (_settings.directory)));
    if (!isDone) {
        const int error = errno;
        std::error_code ignored;
        std::filesystem::remove (path, ignored);
        throw std::system_error (error, std::generic_category (), path.string ());
    }
    if (_current) {
        finishFile ();
    }
    _files[number].size = start.size ();
    _current            = std::move (file);
    _reserved           = reserved;
    _writtenFirst       = std::max<uint64_t> (1, state.firstSequence);
    _needsTruncate      = false;
    _needsSync          = true;
}

void MessageLog::finishFile () {
    const auto& [number, last] = *_files.rbegin ();
    std::ignore                = _current->truncate (last.size);
    // Now, and not all of them together later.
    startSync ();
    makeIndex (number);
    _changed.insert (number);
}

void MessageLog::makeIndex (uint32_t number) const {
    std::vector<std::shared_ptr<Sync>> syncs;
    std::ranges::copy_if (_syncs, std::back_inserter (syncs),
    [number] (const auto& sync) { return sync->number == number; });
    _settings.background ([syncs = std::move (syncs), log = pathOf (number, LOG),
                          index = pathOf (number, INDEX), seed = _settings.seed] {
        if (!std::ranges::all_of (
            syncs, [] (const auto& sync) { return sync->finish (); })) {
            return;
        }
        const auto data = readFile (log);
        if (!data) {
            return;
        }
        const auto content = readLog (*data, seed);
        // Then every start should tell about it.
        if (!content.header || content.damaged > 0 || content.end < content.size) {
            return;
        }
        std::error_code ignored;
        try {
            replaceFile (index, encodeIndex (content, seed));
        } catch (const std::system_error& error) {
            // Starting takes longer without it.
            spdlog::warn ("can not write {}", error.what ());
        }
        if (!std::filesystem::exists (log, ignored)) {
            std::filesystem::remove (index, ignored);
        }
    });
}

MessageLog::Sync::Sync (uint32_t number, std::shared_ptr<File> file, std::filesystem::path directory)
: number (number), _file (std::move (file)), _directory (std::move (directory)) {
}

bool MessageLog::Sync::finish () {
    const std::lock_guard lock (_mutex);
    if (!_isDone && _error.empty ()) {
        // The directory can be gone, when the stream was deleted.
        if (_file->sync () && (syncDirectory (_directory) || errno == ENOENT)) {
            _isDone = true;
        } else {
            _error = lastError ();
            spdlog::error ("can not sync {}: {}", _directory.string (), _error);
        }
    }
    return _isDone;
}

void MessageLog::collectSync () {
    std::erase_if (_syncs, [] (const auto& sync) { return sync->isDone (); });
    if (std::exchange (_needsSync, false)) {
        _syncs.push_back (std::make_shared<Sync> (
        _files.rbegin ()->first, _current, _settings.directory));
    }
}

void MessageLog::startSync () {
    collectSync ();
    for (const auto& sync : _syncs) {
        _settings.background ([sync] { sync->finish (); });
    }
}

bool MessageLog::finishSyncs (std::optional<uint32_t> only) {
    collectSync ();
    for (const auto& sync : _syncs) {
        if ((!only || sync->number == *only) && !sync->finish ()) {
            _error = sync->error ();
            return false;
        }
    }
    return true;
}

bool MessageLog::saveState () {
    if (!flush ()) {
        return false;
    }
    try {
        // It is a part of the header.
        startFile (_files.rbegin ()->first + 1);
        return true;
    } catch (const std::system_error& error) {
        errno = error.code ().value ();
        report ("can not start a file");
        return false;
    }
}

bool MessageLog::syncNow () {
    return finishSyncs (std::nullopt);
}

std::function<bool ()> MessageLog::syncLater () {
    collectSync ();
    return [syncs = _syncs, isWritten = _removed.empty ()] {
        return isWritten && std::ranges::all_of (syncs, [] (const auto& sync) {
            return sync->finish ();
        });
    };
}

bool MessageLog::prepare (uint64_t size) {
    try {
        // Otherwise many notes could fill each new file at once.
        if (_files.rbegin ()->second.size >= _settings.fileSize + 4 * _startSize) {
            startFile (_files.rbegin ()->first + 1);
        }
    } catch (const std::system_error& error) {
        errno = error.code ().value ();
        report ("can not start a file");
        return false;
    }
    const uint64_t start = _files.rbegin ()->second.size;
    if (_needsTruncate) {
        if (!_current->truncate (start)) {
            report ("can not write");
            return false;
        }
        _needsTruncate = false;
        _reserved      = start;
    }
    if (start + size > _reserved) {
        // More than needed, because this takes a moment.
        uint64_t end = start + size + std::clamp (start, MIN_RESERVED, MAX_RESERVED);
        if (!_current->reserve (_reserved, end) &&
        !_current->reserve (_reserved, end = start + size)) {
            report ("can not reserve space");
            return false;
        }
        _reserved = end;
    }
    _hasFailed = false;
    return true;
}

void MessageLog::startBatch () {
    _batch = stanxx::startBatch (_collected);
}

MessageLog::Place MessageLog::add (const LogMessage& message) {
    auto& [number, file] = *_files.rbegin ();
    const Place place{ number, static_cast<uint32_t> (file.size + _collected.size ()) };
    writeMessage (_collected, _settings.seed,
    { message.sequence, message.time, message.subject, message.headers,
    message.data, _batch.has_value () });
    file.firstSequence = file.firstSequence == 0 ? message.sequence : file.firstSequence;
    file.messages++;
    file.messageBytes += file.size + _collected.size () - place.offset;
    return place;
}

void MessageLog::remove (uint64_t sequence, Place place, uint32_t size) {
    LogFile& file = _files.at (place.file);
    file.messages--;
    file.messageBytes -= size;
    _removed.push_back ({ sequence, place.file });
    if (place.file != _files.rbegin ()->first) {
        _changed.insert (place.file);
    }
}

bool MessageLog::flush () {
    // A stream that was never used is at 0, and then goes on at 1.
    const uint64_t first = std::max<uint64_t> (1, _index.logState ().firstSequence);
    // The others are covered by the first one that is left. They stay in the
    // list until that is written.
    const auto covered = std::partition (_removed.begin (), _removed.end (),
    [first] (const Removed& removed) { return removed.sequence >= first; });
    const std::span needed (_removed.begin (), covered);
    // The same is true for one that was skipped.
    const bool hasSkipped = _skipped >= first;
    if (_collected.empty () && needed.empty () && !hasSkipped &&
    first == _writtenFirst && _newNotes.empty ()) {
        _removed.clear ();
        _skipped = 0;
        return true;
    }
    if (!needed.empty () || hasSkipped) {
        std::vector<uint64_t> sequences;
        sequences.reserve (needed.size ());
        for (const auto& removed : needed) {
            sequences.push_back (removed.sequence);
        }
        if (hasSkipped) {
            sequences.push_back (_skipped);
        }
        writeRemoved (_collected, _settings.seed, sequences, _batch.has_value ());
    }
    if (!_newNotes.empty ()) {
        writeNotes (_collected, _settings.seed, first, _newNotes, _batch.has_value ());
    } else if (first != _writtenFirst) {
        writeFirst (_collected, _settings.seed, first, _batch.has_value ());
    }
    if (const auto batch = std::exchange (_batch, std::nullopt)) {
        finishBatch (_collected, _settings.seed, *batch);
    }

    auto& [number, file] = *_files.rbegin ();
    if (_needsTruncate || !_current->write (file.size, _collected.view ()) ||
    (_settings.syncAlways && !_current->sync ())) {
        report ("can not write");
        // Maybe some of it is there, and must not come back later.
        _needsTruncate = !_current->truncate (file.size);
        _reserved      = file.size;
        _collected     = {};
        // What is in _removed stays there for the next time.
        return false;
    }
    file.size += _collected.size ();
    // Large ones are rare, and should not stay forever.
    if (_collected.size () > MAX_RESERVED) {
        _collected = {};
    } else {
        _collected.clear ();
    }
    for (auto& [name, value] : std::exchange (_newNotes, {})) {
        if (value.empty ()) {
            _notes.erase (name);
        } else {
            _notes.insert_or_assign (name, std::move (value));
        }
    }
    _writtenFirst = first;
    _skipped      = 0;
    _needsSync    = !_settings.syncAlways;
    for (const auto& removed : needed) {
        if (const auto old = _files.find (removed.file); old != _files.end ()) {
            old->second.hasGaps = true;
            if (removed.file != number) {
                file.removals[removed.file]++;
            }
        }
    }
    _removed.clear ();
    cleanUp ();
    return true;
}

void MessageLog::forget (uint64_t fromSequence) {
    _collected.clear ();
    _batch.reset ();
    _newNotes.clear ();
    _skipped = 0;
    std::erase_if (_removed, [fromSequence] (const Removed& removed) {
        return removed.sequence >= fromSequence;
    });
}

void MessageLog::restore (std::vector<Restored> messages) {
    for (const auto& message : messages) {
        LogFile& file = _files.at (message.place.file);
        file.messages++;
        file.messageBytes += message.size;
    }
    std::ranges::sort (messages, {}, &Restored::sequence);
    std::erase_if (_removed, [&messages] (const Removed& removed) {
        return std::ranges::binary_search (messages, removed.sequence, {}, &Restored::sequence);
    });
}

void MessageLog::clear () {
    _collected.clear ();
    _batch.reset ();
    _skipped = 0;
    _removed.clear ();
    if (_files.empty ()) {
        // Not loaded yet.
        return;
    }
    const uint32_t last = _files.rbegin ()->first;
    for (auto& [number, file] : _files) {
        file.messages = file.messageBytes = 0;
        file.removals.clear ();
        if (number != last) {
            _changed.insert (number);
        }
    }
    const auto deleteOld = [this, last] {
        while (_files.begin ()->first < last) {
            deleteFile (_files.begin ()->first);
        }
    };
    try {
        startFile (last + 1);
    } catch (const std::system_error&) {
        // Purging must also work when the disk is full.
        if (finishSyncs (last)) {
            deleteOld ();
        }
        try {
            startFile (last + 1);
        } catch (const std::system_error& error) {
            // The next flush () says that all messages are gone.
            errno = error.code ().value ();
            report ("can not start a file");
            return;
        }
    }
    // Only the new file knows how to go on. When it is not safe, the old ones stay
    // until cleanUp () can delete them, and the new one says that they are empty.
    if (finishSyncs (last + 1)) {
        deleteOld ();
        deleteFile (last);
    }
}

void MessageLog::deleteFile (uint32_t number) {
    std::error_code ignored;
    std::filesystem::remove (pathOf (number, LOG), ignored);
    std::filesystem::remove (pathOf (number, INDEX), ignored);
    if (_reading && _reading->first == number) {
        _reading.reset ();
    }
    _files.erase (number);
    _changed.erase (number);
    forgetRemovals (number);
}

// What was removed from this file is really gone now.
void MessageLog::forgetRemovals (uint32_t number) {
    for (auto it = _files.upper_bound (number); it != _files.end (); ++it) {
        if (it->second.removals.erase (number) > 0 &&
        it->first != _files.rbegin ()->first) {
            _changed.insert (it->first);
        }
    }
}

void MessageLog::cleanUp () {
    while (!_changed.empty ()) {
        const uint32_t number = *_changed.begin ();
        LogFile& file         = _files.at (number);
        const bool isEmpty    = file.messages == 0 && file.removals.empty ();
        // The oldest one usually becomes empty soon.
        const bool isWasteful = !file.keep &&
        number != _files.begin ()->first && file.usedBytes () < file.size / 2;
        // Otherwise a power failure could destroy an old message together with
        // the one that replaces it.
        if (((file.hasGaps && isEmpty) || isWasteful) && !syncNow ()) {
            return;
        }
        // The next file must be there in any case. Otherwise the sequence
        // numbers could start again at older ones.
        if (isEmpty && !finishSyncs (std::next (_files.find (number))->first)) {
            return;
        }
        if (isEmpty) {
            deleteFile (number);
            continue;
        }
        _changed.erase (number);
        if (isWasteful) {
            file.keep = !rewrite (number);
            // That takes a while, so the others have to wait for the next time.
            return;
        }
    }
}

bool MessageLog::wipe (uint64_t sequence, Place place, uint32_t size) {
    if (!_files.contains (place.file)) {
        return true;
    }
    try {
        const auto file =
        std::make_shared<File> (pathOf (place.file, LOG), File::Mode::Write);
        std::string record (size, '\0');
        const auto message = file->read (place.offset, record.data (), size) ?
        readMessage (record, _settings.seed) :
        std::nullopt;
        // The file can be a new one without it already.
        if (!message || message->sequence != sequence) {
            return true;
        }
        // It must never come back without its content.
        if (!syncNow ()) {
            return false;
        }
        // Half of it would look like a part of a batch that is missing.
        if (message->isInBatch && !settle (place)) {
            return false;
        }
        // Of the same size, so everything else in the file stays where it is.
        const std::string nothing (size - recordSize (0, 0, 0), '\0');
        Buffer wiped;
        writeMessage (wiped, _settings.seed,
        { sequence, message->time, "", "", nothing, message->isInBatch });
        if (!file->write (place.offset, wiped.view ())) {
            report ("can not write");
            return false;
        }
        _settings.background ([file] { std::ignore = file->sync (); });
        return true;
    } catch (const std::system_error& error) {
        errno = error.code ().value ();
        report ("can not wipe a message");
        return false;
    }
}

bool MessageLog::settle (Place place) {
    LogFile& file = _files.at (place.file);
    if (place.offset < file.settled) {
        return true;
    }
    const bool isCurrent = place.file == _files.rbegin ()->first;
    const auto output    = isCurrent ?
       _current :
       std::make_shared<File> (pathOf (place.file, LOG), File::Mode::Write);
    Buffer record;
    writeSettled (record, _settings.seed, file.size);
    // Finished files are not part of syncNow ().
    if ((isCurrent && _needsTruncate) ||
    !output->write (file.size, record.view ()) || (!isCurrent && !output->sync ())) {
        report ("can not write");
        const bool isCut = output->truncate (file.size);
        if (isCurrent) {
            _needsTruncate = !isCut;
            _reserved      = file.size;
        }
        return false;
    }
    file.settled = file.size;
    file.size += record.size ();
    if (!isCurrent) {
        makeIndex (place.file);
        return true;
    }
    _needsSync = true;
    return syncNow ();
}

bool MessageLog::isAlive (const LogEntry& entry, uint32_t number) const {
    const auto place = _index.placeOf (entry.sequence);
    return place && place->file == number && place->offset == entry.offset;
}

std::optional<uint32_t> MessageLog::removedFrom (uint64_t sequence, uint32_t number) const {
    const auto& removals = _files.at (number).removals;
    // The last file that starts before it. There are only a few to try.
    for (auto it = removals.rbegin (); it != removals.rend (); ++it) {
        if (_files.at (it->first).firstSequence <= sequence) {
            // Belongs to one in between, which does not need it any more.
            const auto next =
            std::find_if (_files.upper_bound (it->first), _files.end (),
            [] (const auto& entry) { return entry.second.firstSequence > 0; });
            return next == _files.end () || sequence < next->second.firstSequence ?
            std::optional (it->first) :
            std::nullopt;
        }
    }
    return std::nullopt;
}

// Leaves out everything that is no longer needed.
bool MessageLog::rewrite (uint32_t number) {
    const auto path   = pathOf (number, LOG);
    const auto data   = readFile (path);
    const auto before = data ? readLog (*data, _settings.seed) : LogContent{};
    // Better keep what is damaged.
    if (!before.header || before.damaged > 0 || before.end < before.size) {
        return false;
    }
    LogFile& file    = _files.at (number);
    LogHeader header = *before.header;
    header.id        = randomNumber ();
    // Newer files have them, so they are left out here.
    header.hasNotes |= !before.notes || !before.notes->empty ();
    Buffer after (header.encode (_settings.seed));
    std::vector<std::pair<uint64_t, uint32_t>> moved;
    std::vector<uint64_t> removed;
    std::map<uint32_t, uint64_t> removals;
    const auto writeCollected = [&] {
        writeRemoved (after, _settings.seed, removed);
        removed.clear ();
    };
    for (const auto& entry : before.entries) {
        if (entry.kind == LogEntry::Kind::Message && isAlive (entry, number)) {
            writeCollected ();
            moved.emplace_back (entry.sequence, static_cast<uint32_t> (after.size ()));
            const auto record =
            std::string_view (*data).substr (entry.offset, entry.size);
            auto message = readMessage (record, _settings.seed);
            if (message && message->isInBatch) {
                // It is safe by now, so it does not need the others any more.
                message->isInBatch = false;
                writeMessage (after, _settings.seed, *message);
            } else {
                after.append (record);
            }
        } else if (entry.kind == LogEntry::Kind::Removed) {
            if (const auto older = removedFrom (entry.sequence, number)) {
                removed.push_back (entry.sequence);
                removals[*older]++;
            }
        }
    }
    writeCollected ();
    try {
        // Either one is good after a power failure.
        std::ignore = replaceFile (path, after.view ());
    } catch (const std::system_error& error) {
        spdlog::warn ("can not make {} smaller: {}", path.string (), error.what ());
        return false;
    }
    if (_reading && _reading->first == number) {
        _reading.reset ();
    }
    _index.move (number, moved);
    file.size     = after.size ();
    file.removals = std::move (removals);
    file.hasGaps  = false;
    file.settled  = 0;
    makeIndex (number);
    forgetRemovals (number);
    return true;
}

std::optional<LogMessage> MessageLog::read (Place place, uint32_t size) {
    const auto& [last, file] = *_files.rbegin ();
    if (place.file == last && place.offset >= file.size) {
        return readMessage (
        _collected.view ().substr (place.offset - file.size, size), _settings.seed);
    }
    _readBuffer.resize (size);
    try {
        if (place.file != last && (!_reading || _reading->first != place.file)) {
            _reading.reset ();
            _reading.emplace (std::piecewise_construct,
            std::forward_as_tuple (place.file),
            std::forward_as_tuple (pathOf (place.file, LOG), File::Mode::Read));
        }
    } catch (const std::system_error& error) {
        spdlog::error ("can not read a message: {}", error.what ());
        return std::nullopt;
    }
    const File& from  = place.file == last ? *_current : _reading->second;
    const auto result = from.read (place.offset, _readBuffer.data (), size) ?
    readMessage (_readBuffer, _settings.seed) :
    std::nullopt;
    if (!result) {
        spdlog::error ("a message in {} is damaged", pathOf (place.file, LOG).string ());
    }
    return result;
}

} // namespace stanxx
