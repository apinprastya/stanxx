#include "consumer_log.h"
#include "checksum.h"
#include "varint.h"
#include <algorithm>
#include <cerrno>
#include <charconv>
#include <cstring>
#include <fmt/format.h>
#include <map>
#include <set>
#include <spdlog/spdlog.h>
#include <system_error>

namespace stanxx {

namespace {

// A file is this text and then records, one after the other:
//
//   checksum 8 | size of the content 4 | kind 1 | content
//
// The numbers of the first part are little endian.
constexpr std::string_view MAGIC    = "SXCONS1\n";
constexpr const char* EXTENSION     = ".consumers";
constexpr size_t CHECKSUM_SIZE      = 8;
constexpr size_t RECORD_START       = CHECKSUM_SIZE + 5;
constexpr uint64_t SMALLEST_CHANGES = 4 * 1024 * 1024;

// The content starts with the number of the consumer. Unchecked, Checked and
// StartEnds have none.
enum Kind : char {
    Consumer  = 'C',
    Changes   = 'D',
    Removal   = 'R',
    Unchecked = 'U',
    // The one before does not count any more.
    Checked   = 'V',
    StartEnds = 'E'
};

std::optional<uint32_t> numberOf (const std::filesystem::path& path) {
    const std::string name = path.stem ().string ();
    uint32_t result{};
    const char* end          = name.data () + name.size ();
    const auto [stop, error] = std::from_chars (name.data (), end, result);
    return path.extension () == EXTENSION && error == std::errc () && stop == end ?
    std::optional (result) :
    std::nullopt;
}

std::set<uint32_t> findFiles (const std::filesystem::path& directory) {
    std::set<uint32_t> result;
    for (const auto& entry : std::filesystem::directory_iterator (directory)) {
        if (const auto number = numberOf (entry.path ())) {
            result.insert (*number);
        }
    }
    return result;
}

uint64_t seedOf (uint64_t seed, uint32_t number) {
    // So that nothing from another file looks valid.
    return seed + number;
}

std::string_view takeText (std::string_view& data) {
    const auto size = takeNumber (data);
    if (!size || *size > data.size ()) {
        throw std::runtime_error ("the record of a consumer is not complete");
    }
    const auto result = data.substr (0, *size);
    data.remove_prefix (*size);
    return result;
}

} // namespace

void ConsumerLog::Records::add (char kind, std::string_view content) {
    const auto size = static_cast<uint32_t> (content.size ());
    const size_t at = _data.size ();
    _data.resize (at + RECORD_START);
    std::memcpy (_data.data () + at + CHECKSUM_SIZE, &size, sizeof (size));
    _data[at + RECORD_START - 1] = kind;
    _data += content;
}

void ConsumerLog::Records::addConsumer (const SavedConsumer& consumer) {
    std::string content;
    appendNumber (content, consumer.id);
    for (const auto& text : { consumer.name, toJson (consumer.config, false).dump () }) {
        appendNumber (content, text.size ());
        content += text;
    }
    appendState (content, consumer.state);
    add (Kind::Consumer, content);
}

void ConsumerLog::Records::addChanges (uint64_t id,
const ConsumerState& positions,
std::span<const MessageChange> changes) {
    std::string content;
    appendNumber (content, id);
    appendChanges (content, positions, changes);
    add (Kind::Changes, content);
}

void ConsumerLog::Records::addRemoval (uint64_t id) {
    std::string content;
    appendNumber (content, id);
    add (Kind::Removal, content);
}

void ConsumerLog::Records::addUnchecked () {
    add (Kind::Unchecked, "");
    _isUnchecked = true;
}

ConsumerLog::ConsumerLog (Settings settings)
: _settings (std::move (settings)) {
}

ConsumerLog::~ConsumerLog () {
    if (_file) {
        startSync ();
    }
}

std::filesystem::path ConsumerLog::pathOf (uint32_t number) const {
    return _settings.directory / fmt::format ("{:010}{}", number, EXTENSION);
}

void ConsumerLog::report (const char* what) {
    _error = lastError ();
    if (!std::exchange (_hasFailed, true)) {
        spdlog::error ("{} in {}: {}", what, _settings.directory.string (), _error);
    }
}

std::string ConsumerLog::encode (const Records& records, uint32_t number) const {
    std::string result = records._data;
    for (size_t at = 0; at < result.size ();) {
        uint32_t size{};
        std::memcpy (&size, result.data () + at + CHECKSUM_SIZE, sizeof (size));
        const size_t total  = RECORD_START + size;
        const uint64_t mark = checksum (seedOf (_settings.seed, number),
        std::string_view (result).substr (at + CHECKSUM_SIZE, total - CHECKSUM_SIZE));
        std::memcpy (result.data () + at, &mark, sizeof (mark));
        at += total;
    }
    return result;
}

bool ConsumerLog::read (std::string_view file, uint32_t number, Content& content) const {
    if (!file.starts_with (MAGIC)) {
        return false;
    }
    file.remove_prefix (MAGIC.size ());
    std::map<uint64_t, SavedConsumer> consumers;
    bool isComplete = false;
    while (file.size () >= RECORD_START) {
        uint64_t mark{};
        uint32_t size{};
        std::memcpy (&mark, file.data (), sizeof (mark));
        std::memcpy (&size, file.data () + CHECKSUM_SIZE, sizeof (size));
        if (size > file.size () - RECORD_START ||
        mark !=
        checksum (seedOf (_settings.seed, number),
        file.substr (CHECKSUM_SIZE, RECORD_START - CHECKSUM_SIZE + size))) {
            break;
        }
        const char kind       = file[RECORD_START - 1];
        std::string_view rest = file.substr (RECORD_START, size);
        file.remove_prefix (RECORD_START + size);
        if (kind == Kind::StartEnds) {
            isComplete = true;
            continue;
        }
        const uint64_t id = takeNumber (rest).value_or (0);
        if (kind == Kind::Consumer) {
            SavedConsumer consumer;
            consumer.id   = id;
            consumer.name = takeText (rest);
            consumer.config =
            readConsumerConfig (nlohmann::json::parse (takeText (rest)), true);
            // Must not run without something that it was made for.
            if (!consumer.config.unsupported.empty ()) {
                throw std::runtime_error ("consumer " + consumer.name +
                " needs something that is not supported: " +
                consumer.config.unsupported.front ());
            }
            consumer.state = takeState (rest);
            content.hasOtherConsumers |= isComplete && consumers.contains (id);
            consumers.insert_or_assign (id, std::move (consumer));
        } else if (kind == Kind::Changes) {
            applyChanges (rest, consumers.at (id).state, content.released);
        } else if (kind == Kind::Removal) {
            consumers.erase (id);
            content.hasOtherConsumers = true;
        } else if (kind == Kind::Unchecked || kind == Kind::Checked) {
            content.isUnchecked = kind == Kind::Unchecked;
        } else {
            throw std::runtime_error ("the consumers are from another version");
        }
    }
    content.isDamaged |= !file.empty ();
    if (isComplete) {
        content.consumers.clear ();
        for (auto& [id, consumer] : consumers) {
            content.consumers.push_back (std::move (consumer));
        }
    }
    return isComplete;
}

ConsumerLog::Content ConsumerLog::load () {
    Content result;
    bool isComplete = false;
    // The last one counts. An older one is only there when the last one was maybe
    // not safe yet, and that one knows whether all messages must be checked.
    for (const uint32_t number : findFiles (_settings.directory)) {
        result.exists   = true;
        const auto path = pathOf (number);
        const auto data = readFile (path);
        if (!data) {
            throw std::system_error (errno, std::generic_category (), path.string ());
        }
        Content content{ .released = std::move (result.released) };
        const bool isGood = read (*data, number, content);
        result.released   = std::move (content.released);
        if (isGood) {
            isComplete               = true;
            result.consumers         = std::move (content.consumers);
            result.hasOtherConsumers = content.hasOtherConsumers;
            result.isUnchecked       = content.isUnchecked;
            result.isDamaged         = content.isDamaged;
        }
        if (content.isDamaged) {
            spdlog::warn ("{} ends with an unfinished write", path.string ());
        }
        _number = number;
    }
    if (result.exists && !isComplete) {
        // Only when nobody has heard about any consumer yet, or something has
        // destroyed the file.
        spdlog::error ("the consumers in {} are lost", _settings.directory.string ());
        result.isDamaged = true;
    }
    return result;
}

bool ConsumerLog::start (const Records& consumers, bool sync, std::function<bool ()> syncStream) {
    const uint32_t number = _number + 1;
    const auto path       = pathOf (number);
    Records all           = consumers;
    if (syncStream) {
        all.addUnchecked ();
    }
    all.add (Kind::StartEnds, "");
    const std::string data = std::string (MAGIC) + encode (all, number);
    std::shared_ptr<Directory> directory;
    std::shared_ptr<File> file;
    std::error_code ignored;
    try {
        directory = std::make_shared<Directory> (_settings.directory);
        file      = std::make_shared<File> (path, File::Mode::Create);
    } catch (const std::system_error& error) {
        errno = error.code ().value ();
        report ("can not write the consumers");
        return false;
    }
    if (!file->write (0, data) || (sync && !(file->sync () && directory->sync ()))) {
        report ("can not write the consumers");
        std::filesystem::remove (path, ignored);
        return false;
    }
    std::vector<std::filesystem::path> old;
    try {
        for (const uint32_t other : findFiles (_settings.directory)) {
            if (other < number) {
                old.push_back (pathOf (other).filename ());
            }
        }
    } catch (const std::system_error& error) {
        spdlog::warn ("can not find old files: {}", error.what ());
    }
    _number       = number;
    _file         = file;
    _size         = data.size ();
    _startSize    = data.size ();
    _needsSync    = false;
    _hasFailed    = false;
    _isPlaced     = std::make_shared<std::atomic<bool>> (sync);
    _isStreamSafe = nullptr;
    if (syncStream) {
        _isStreamSafe = std::make_shared<std::atomic<bool>> (false);
        _settings.background ([isSafe = _isStreamSafe, syncStream = std::move (syncStream)] {
            *isSafe = syncStream ();
        });
    }
    // When this runs, a new stream can have the name of this one, with files
    // that have the same names.
    const auto removeOld = [directory, old = std::move (old)] {
        for (const auto& name : old) {
            directory->remove (name);
        }
    };
    if (sync) {
        removeOld ();
        return true;
    }
    _settings.background (
    [file, directory, removeOld, isPlaced = _isPlaced, path = _settings.directory] {
        if (file->sync () && directory->sync ()) {
            *isPlaced = true;
            removeOld ();
        } else {
            spdlog::error ("can not sync {}: {}", path.string (), lastError ());
        }
    });
    return true;
}

bool ConsumerLog::finishSync () {
    if (!_file->sync () || (!*_isPlaced && !syncDirectory (_settings.directory))) {
        return false;
    }
    *_isPlaced = true;
    _needsSync = false;
    return true;
}

bool ConsumerLog::append (const Records& records, bool sync) {
    const bool isChecked = _isStreamSafe && *_isStreamSafe;
    std::string data     = encode (records, _number);
    if (isChecked) {
        Records checked;
        checked.add (Kind::Checked, "");
        data.insert (0, encode (checked, _number));
    }
    if (!_file->write (_size, data) || (sync && !finishSync ())) {
        report ("can not write the consumers");
        // Maybe some of it is there, and must not come back after a restart.
        std::ignore = _file->truncate (_size);
        return false;
    }
    _hasFailed = false;
    if (isChecked || records._isUnchecked) {
        // A new note must stay.
        _isStreamSafe = nullptr;
    }
    _size += data.size ();
    _needsSync = _needsSync || !sync;
    return true;
}

bool ConsumerLog::isLarge () const {
    return _file && _size - _startSize > SMALLEST_CHANGES + 2 * _startSize;
}

void ConsumerLog::startSync () {
    if (_file && _isStreamSafe && *_isStreamSafe && !append ({}, false)) {
        // Then the next start checks more than it has to.
        _isStreamSafe = nullptr;
    }
    if (_file && std::exchange (_needsSync, false)) {
        _settings.background ([file = _file, directory = _settings.directory] {
            if (!file->sync ()) {
                spdlog::error ("can not sync {}: {}", directory.string (), lastError ());
            }
        });
    }
}

} // namespace stanxx
