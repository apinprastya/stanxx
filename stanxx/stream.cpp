#include "stream.h"
#include "checksum.h"
#include "duration.h"
#include "file.h"
#include "message_headers.h"
#include "schedule.h"
#include "subject.h"
#include "varint.h"
#include <algorithm>
#include <cctype>
#include <charconv>
#include <fmt/format.h>
#include <random>
#include <spdlog/spdlog.h>
#include <system_error>

namespace stanxx {

namespace {

// These would mean something else in another stream.
std::string withoutExpectations (std::string_view headers) {
    std::string result (headers);
    for (const std::string_view prefix : { "Nats-Expected-", "Nats-Batch-" }) {
        if (result.contains (prefix)) {
            result = removeHeadersWith (result, prefix);
        }
    }
    return result;
}

} // namespace

namespace {

constexpr int64_t SECOND          = 1'000'000'000;
constexpr const char* CONFIG_FILE = "stream.json";
constexpr int FORMAT              = 1;
// The notes of sources start with a name, which can not have this.
constexpr char SCHEDULE_NOTE = ' ';

// A small stream must be able to give back space, so its files are smaller.
uint64_t fileSize (const StreamConfig& config) {
    constexpr uint64_t SMALLEST = 256 * 1024, LARGEST = 32 * 1024 * 1024;
    return config.maxBytes > 0 ?
    std::clamp (static_cast<uint64_t> (config.maxBytes) / 4, SMALLEST, LARGEST) :
    LARGEST;
}

std::optional<MessageLog::Settings> logSettings (const StreamConfig& config,
uint64_t seed,
const std::optional<Stream::Files>& files) {
    if (!files) {
        return std::nullopt;
    }
    return MessageLog::Settings{ files->directory, seed, fileSize (config),
        files->syncAlways && !config.isAsync, files->background };
}

// The directory for a directory.
void createParent (const std::filesystem::path& directory) {
    const auto parent = directory.parent_path ();
    // Otherwise a power failure could remove it with all that is in there.
    if (std::filesystem::create_directories (parent) &&
    !syncDirectory (parent.parent_path ())) {
        throw std::system_error (errno, std::generic_category (), parent.string ());
    }
}

} // namespace

Stream::Stream (Saved saved,
StorageUsage& account,
StorageUsage& server,
const std::optional<Files>& files)
: _config (std::move (saved.config)), _files (files), _created (saved.created),
  _seed (saved.seed), _store (_config, logSettings (_config, _seed, _files)),
  _fastBatches (
  std::make_unique<FastBatches> (std::make_shared<SharedBatches> (), _config.name, !files)),
  _schedules (files.has_value ()), _accountUsage (account), _serverUsage (server) {
    if (_files) {
        _consumerLog.emplace (
        ConsumerLog::Settings{ _files->directory, _seed, _files->background });
    }
    readTransforms ();
}

Stream::Stream (StreamConfig config,
StorageUsage& account,
StorageUsage& server,
const std::optional<Files>& files)
: Stream (create (std::move (config), files), account, server, files) {
}

bool Stream::isUnfinished (const std::filesystem::path& directory) {
    // It is the first file, and the messages come later.
    if (std::filesystem::exists (directory / CONFIG_FILE)) {
        return false;
    }
    return std::ranges::none_of (std::filesystem::directory_iterator (directory),
    [] (const auto& entry) { return entry.path ().extension () == ".log"; });
}

Stream::Saved Stream::create (StreamConfig config, const std::optional<Files>& files) {
    std::random_device random;
    Saved result{ std::move (config), currentTime (),
        uint64_t{ random () } << 32 | random () };
    if (files) {
        createParent (files->directory);
        if (!std::filesystem::create_directory (files->directory)) {
            throw std::system_error (std::make_error_code (std::errc::file_exists),
            files->directory.string ());
        }
        try {
            if (!save (files->directory, result) ||
            !syncDirectory (files->directory.parent_path ())) {
                throw std::system_error (
                errno, std::generic_category (), files->directory.string ());
            }
        } catch (...) {
            std::error_code ignored;
            std::filesystem::remove_all (files->directory, ignored);
            throw;
        }
    }
    return result;
}

bool Stream::save (const std::filesystem::path& directory, const Saved& saved) {
    const nlohmann::json content{ { "format", FORMAT }, { "created", saved.created },
        { "seed", saved.seed }, { "config", toJson (saved.config, false) } };
    // So that a damaged one is not used by mistake.
    const std::string text = content.dump ();
    return replaceFile (directory / CONFIG_FILE,
    nlohmann::json{ { "stream", text }, { "checksum", checksum (0, text) } }.dump (2) + "\n");
}

Stream::Saved Stream::readSaved (const std::filesystem::path& directory) {
    const auto path = directory / CONFIG_FILE;
    const auto text = readFile (path);
    if (!text) {
        throw std::system_error (errno, std::generic_category (), path.string ());
    }
    const auto file   = nlohmann::json::parse (*text);
    const auto stream = file.at ("stream").get<std::string> ();
    if (file.at ("checksum").get<uint64_t> () != checksum (0, stream)) {
        throw std::runtime_error (path.string () + " is damaged");
    }
    const auto content = nlohmann::json::parse (stream);
    if (content.at ("format").get<int> () != FORMAT) {
        throw std::runtime_error (path.string () + " is from another version");
    }
    Saved result{ readStreamConfig (content.at ("config").dump (), true),
        content.at ("created").get<Timestamp> (), content.at ("seed").get<uint64_t> () };
    return result;
}

void Stream::readTransforms () {
    const auto read = [] (const auto& renaming) {
        return renaming ? makeTransform (*renaming) : std::nullopt;
    };
    _transform = read (_config.subjectTransform);
    _republish = read (_config.republish);
}

std::unique_ptr<Stream>
Stream::load (StorageUsage& account, StorageUsage& server, const Files& files, Timestamp now) {
    std::unique_ptr<Stream> result (
    new Stream (readSaved (files.directory), account, server, files));
    result->loadIds (now);
    auto& log = *result->_store.log ();
    result->loadPositions (log.notes (), log.notesUntil ());
    result->loadSchedules (result->_store.takeScheduled (), log.notes ());
    result->_consumers = result->_consumerLog->load ();
    result->expire (now);
    result->reportUsage ();
    return result;
}

// So that a client can safely try again after a crash of the server.
void Stream::loadIds (Timestamp now) {
    const auto state = _store.state ();
    if (const auto last = _store.find (state.lastSequence)) {
        _lastId = _flushedId = findHeader (last->headers, "Nats-Msg-Id");
    }
    const uint64_t start = _store.sequenceAt (now - _config.duplicateWindow + 1);
    _store.visitWithHeaders (start, [this] (const StoredMessage& message) {
        if (const auto id = findHeader (message.headers, "Nats-Msg-Id"); !id.empty ()) {
            _ids.insert_or_assign (
            std::string (id), KnownId{ message.sequence, message.time });
            _idTimes.push_back ({ std::string (id), message.time });
        }
    });
}

void Stream::loadPositions (const Notes& known, uint64_t until) {
    for (const auto& [name, value] : known) {
        if (name.starts_with (SCHEDULE_NOTE)) {
            continue;
        }
        std::string_view rest    = value;
        const uint64_t sequence  = takeNumber (rest).value_or (0);
        _positions[name].current = { sequence, std::string (rest) };
        _positions[name].flushed = _positions[name].current;
    }
    if (_config.sources.empty ()) {
        return;
    }
    // Written by another version, or a part of a backup.
    std::unordered_map<std::string, std::vector<std::string>> byStream;
    for (const auto& source : _config.sources) {
        const std::string name = source.indexName ();
        _positions.try_emplace (name);
        byStream[name.substr (0, name.find (' '))].push_back (name);
    }
    _store.visitWithHeaders (until + 1, [&] (const StoredMessage& message) {
        const auto mark = readSourceMark (findHeader (message.headers, SOURCE_MARK));
        if (!mark) {
            return;
        }
        const auto apply = [&mark] (SourcePosition& position) {
            if (mark->identity != position.identity && !mark->identity.empty ()) {
                // A new stream starts again at the front.
                position = { mark->sequence, mark->identity };
            }
            position.sequence = std::max (position.sequence, mark->sequence);
        };
        if (!mark->indexName.empty ()) {
            if (const auto it = _positions.find (mark->indexName);
                it != _positions.end ()) {
                apply (it->second.current);
            }
        } else if (const auto it = byStream.find (mark->stream); it != byStream.end ()) {
            for (const auto& name : it->second) {
                apply (_positions[name].current);
            }
        }
    });
    for (auto& [name, position] : _positions) {
        position.flushed = position.current;
    }
}

void Stream::loadSchedules (const std::vector<uint64_t>& sequences, const Notes& known) {
    for (const uint64_t sequence : sequences) {
        // Its time can be over by now. Then it is sent once, and not as often
        // as it was missed.
        if (const auto message = _store.find (sequence);
            message && _store.findLastSequence (message->subject) == sequence) {
            track (message->subject, message->headers, sequence, message->time,
            message->time);
        }
    }
    _schedules.keep ();
    for (const auto& [name, value] : known) {
        if (!name.starts_with (SCHEDULE_NOTE)) {
            continue;
        }
        const std::string subject = name.substr (1);
        std::string_view rest     = value;
        const uint64_t sequence   = takeNumber (rest).value_or (0);
        const auto time = static_cast<Timestamp> (takeNumber (rest).value_or (0));
        const auto* schedule = _schedules.find (subject);
        if (schedule && schedule->sequence == sequence) {
            _schedules.set (subject, { sequence, time, true });
        } else {
            // Was removed while the server could not notice.
            _store.log ()->note (name, "");
        }
    }
    _schedules.keep ();
}

// The files must know which ones were sent.
void Stream::noteSchedules () {
    auto* const log = _store.log ();
    if (!log) {
        return;
    }
    for (const auto& [subject, before] : _schedules.changes ()) {
        const auto* now = _schedules.find (subject);
        if (!(now && now->wasSent) && !(before && before->wasSent)) {
            continue;
        }
        std::string value;
        if (now && now->wasSent) {
            appendNumber (value, now->sequence);
            appendNumber (value, static_cast<uint64_t> (now->time));
        }
        log->note (SCHEDULE_NOTE + subject, std::move (value));
    }
}

void Stream::describeSources (nlohmann::json& info) const {
    const auto describe = [this] (const SourceConfig& source) {
        const auto status = sourceStatus ? sourceStatus (source) : SourceStatus{};
        return describeSource (source, status,
        _config.mirror ? 0 : sourcePosition (source.indexName ()).sequence);
    };
    if (_config.mirror) {
        info["mirror"] = describe (*_config.mirror);
    }
    for (const auto& source : _config.sources) {
        info["sources"].push_back (describe (source));
    }
}

SourcePosition Stream::sourcePosition (std::string_view indexName) const {
    const auto it = _positions.find (indexName);
    return it == _positions.end () ? SourcePosition{} : it->second.current;
}

void Stream::setSourcePosition (std::string_view indexName, SourcePosition position) {
    auto it = _positions.find (indexName);
    if (it == _positions.end ()) {
        it = _positions.emplace (indexName, Position{}).first;
    }
    it->second.current = std::move (position);
    if (!std::exchange (it->second.isChanged, true)) {
        _changedPositions.push_back (&*it);
    }
}

std::string Stream::identity () const {
    return hashText (formatTime (_created));
}

void Stream::prepare (uint64_t size) {
    if (auto* log = _store.log ()) {
        _refusal = log->prepare (size) ? "" : log->error ();
    }
}

std::optional<Stream::Failure> Stream::flush () {
    if (auto* log = _store.log ()) {
        for (const auto* entry : _changedPositions) {
            std::string value;
            appendNumber (value, entry->second.current.sequence);
            log->note (entry->first, value + entry->second.current.identity);
        }
    }
    noteSchedules ();
    const auto failed = _store.flush ();
    for (auto* entry : std::exchange (_changedPositions, {})) {
        auto& [current, flushed, isChanged] = entry->second;
        (failed ? current : flushed)        = failed ? flushed : current;
        isChanged                           = false;
    }
    if (!failed) {
        _flushedId = _lastId;
        _schedules.keep ();
        _fastBatches->keep ();
        return std::nullopt;
    }
    if (!_schedules.changes ().empty ()) {
        // Trying again at once would not help.
        _scheduleAt = currentTime () + SECOND;
    }
    _schedules.takeBack ();
    // Otherwise the next try would look like a duplicate.
    while (!_idTimes.empty ()) {
        const auto known = _ids.find (_idTimes.back ().id);
        if (known == _ids.end () || known->second.sequence < *failed) {
            break;
        }
        _ids.erase (known);
        _idTimes.pop_back ();
    }
    _lastId = _flushedId;
    _republications.clear ();
    reportUsage ();
    Failure result{ *failed, JetStreamError (503, 10077, _store.log ()->error ()) };
    _fastBatches->takeBack (result.error);
    return result;
}

void Stream::requireFlush (int code) {
    if (const auto failure = flush ()) {
        throw JetStreamError (500, code, failure->error.what ());
    }
}

void Stream::startSync () {
    if (auto* log = _store.log ()) {
        log->startSync ();
        _consumerLog->startSync ();
    }
}

std::function<bool ()> Stream::syncLater () {
    return _store.log ()->syncLater ();
}

void Stream::moveFiles (const std::filesystem::path& target) {
    std::filesystem::rename (_files->directory, target);
    syncDirectory (_files->directory.parent_path ());
    _store.log ()->abandon ();
    _consumerLog->abandon ();
}

Stream::~Stream () {
    releaseUsage ();
}

void Stream::releaseUsage () {
    // The usages can be gone after the first time.
    if (const int64_t bytes = std::exchange (_reported, 0); bytes != 0) {
        _accountUsage.used -= bytes;
        _serverUsage.used -= bytes;
    }
}

void Stream::reportUsage () {
    const auto bytes = static_cast<int64_t> (_store.state ().bytes);
    if (bytes != _reported) {
        _accountUsage.used += bytes - _reported;
        _serverUsage.used += bytes - _reported;
        _reported = bytes;
    }
}

namespace {

// Like in nats-server, anything else is a number that never fits.
uint64_t parseSequence (std::string_view text) {
    uint64_t result{};
    const char* end          = text.data () + text.size ();
    const auto [stop, error] = std::from_chars (text.data (), end, result);
    return error == std::errc () && stop == end && result <= INT64_MAX ? result : UINT64_MAX;
}

JetStreamError wrongSequence (uint64_t last) {
    return { 400, 10071, fmt::format ("wrong last sequence: {}", last) };
}

JetStreamError missingSequence () {
    return { 400, 10193, "missing sequence for expected last sequence per subject" };
}

JetStreamError originNotAllowed () {
    return { 400, 10227, "message stream source header is not allowed" };
}

JetStreamError noResources () {
    return { 503, 10023, "insufficient resources" };
}

JetStreamError noAccountResources () {
    return { 400, 10002, "resource limits exceeded for account" };
}

JetStreamError invalidTimeToLive () {
    return { 400, 10165, "invalid per-message TTL" };
}

void checkHeaderSize (std::string_view headers) {
    if (headers.size () > UINT16_MAX) {
        throw JetStreamError (400, 10097, "header size exceeds maximum allowed of 64k");
    }
}

constexpr const char* LAST_ID   = "Nats-Expected-Last-Msg-Id";
constexpr const char* BATCH_ID  = "Nats-Batch-Id";
constexpr const char* INCREMENT = "Nats-Incr";
constexpr const char* SAME_SUBJECT =
"Nats-Expected-Last-Subject-Sequence-Subject";
constexpr const char* REQUEST_INFO = "Nats-Request-Info";
constexpr const char* TTL          = "Nats-TTL";

constexpr const char* SCHEDULE_TTL    = "Nats-Schedule-TTL";
constexpr const char* SCHEDULE_ROLLUP = "Nats-Schedule-Rollup";
constexpr const char* SCHEDULE_TARGET = "Nats-Schedule-Target";
constexpr const char* SCHEDULE_SOURCE = "Nats-Schedule-Source";
// The value of SCHEDULE_NEXT when nothing comes after this message.
constexpr const char* ENDS_SCHEDULE = "purge";

std::string lowerCase (std::string_view text) {
    std::string result (text);
    std::ranges::transform (result, result.begin (),
    [] (unsigned char c) { return static_cast<char> (std::tolower (c)); });
    return result;
}

bool isLiteral (std::string_view subject) {
    return subject.find_first_of (" \t\r\n\f") == std::string_view::npos &&
    subject.size () <= MAX_SUBJECT && isPublishSubject (subject);
}

JetStreamError wrongSequenceInBatch () {
    return { 400, 10164, "wrong last sequence" };
}

JetStreamError tooLarge () {
    return { 400, 10054, "message size exceeds maximum allowed" };
}

JetStreamError refusal (MessageStore::Error error) {
    using enum MessageStore::Error;
    return { 503, 10077,
        error == MaxMessages ? "maximum messages exceeded" :
        error == MaxBytes    ? "maximum bytes exceeded" :
        error == TooLarge    ? "message too large" :
                               "maximum messages per subject exceeded" };
}

} // namespace

JetStreamError Stream::wrongId () const {
    return { 400, 10070, "wrong last msg ID: " + _lastId };
}

void Stream::checkName (std::string_view headers) const {
    if (const auto name = findHeader (headers, "Nats-Expected-Stream");
        !name.empty () && name != _config.name) {
        throw JetStreamError (400, 10060, "expected stream does not match");
    }
}

void Stream::checkIncrement (const NewMessage& message) const {
    const auto header = [&message] (std::string_view name) {
        return findHeader (message.headers, name);
    };
    const auto increment = header (INCREMENT);
    if (increment.empty ()) {
        return;
    }
    const auto invalid = [] {
        return JetStreamError (400, 10171, "message counter increment is invalid");
    };
    if (!Integer::parse (increment)) {
        throw invalid ();
    }
    if (!_config.allowsCounter) {
        throw JetStreamError (400, 10168, "message counters is disabled");
    }
    if (!message.data.empty ()) {
        throw JetStreamError (400, 10170, "message counter has payload");
    }
    for (const char* other : { "Nats-Rollup", "Nats-Expected-Stream",
         "Nats-Expected-Last-Msg-Id", "Nats-Expected-Last-Sequence",
         "Nats-Expected-Last-Subject-Sequence", SAME_SUBJECT }) {
        if (!header (other).empty ()) {
            throw invalid ();
        }
    }
}

bool Stream::hasSubject (std::string_view subject) const {
    return std::ranges::any_of (_config.subjects,
    [subject] (const auto& pattern) { return matchesPattern (subject, pattern); });
}

bool Stream::checkSchedule (NewMessage& message, const BatchChanges& before) const {
    const auto header = [&message] (std::string_view name) {
        return findHeader (message.headers, name);
    };
    const auto disabled = [] {
        return JetStreamError (400, 10188, "message schedules is disabled");
    };
    const auto invalidRollup = [] {
        return JetStreamError (400, 10192, "message schedules invalid rollup");
    };
    if (!message.headers.contains (SCHEDULE)) {
        return false;
    }
    std::optional<Schedule> schedule;
    try {
        schedule            = Schedule::read (message.headers);
        const Timestamp now = currentTime ();
        if (schedule && !schedule->next (now, now)) {
            throw JetStreamError (400, 10189, "message schedules pattern is invalid");
        }
    } catch (const JetStreamError&) {
        if (!_config.allowsSchedules) {
            throw disabled ();
        }
        throw;
    }
    if (schedule) {
        if (!_config.allowsSchedules) {
            throw disabled ();
        }
        const auto timeToLive = header (SCHEDULE_TTL);
        if (!parseTimeToLive (timeToLive)) {
            throw JetStreamError (400, 10191, "message schedules invalid per-message TTL");
        }
        if (const auto rollup = header (SCHEDULE_ROLLUP); !rollup.empty () && rollup != "sub") {
            throw invalidRollup ();
        }
        if (!timeToLive.empty () && !_config.allowsTtl) {
            throw JetStreamError (400, 10166, "per-message TTL is disabled");
        }
        const auto target = header (SCHEDULE_TARGET);
        const auto source = header (SCHEDULE_SOURCE);
        const JetStreamError wrongTarget (400, 10190, "message schedules target is invalid");
        const JetStreamError wrongSource (400, 10203, "message schedules source is invalid");
        if (!isLiteral (target) || target == message.subject) {
            throw wrongTarget;
        }
        if (!source.empty () &&
        (!isLiteral (source) || source == target || source == message.subject)) {
            throw wrongSource;
        }
        if (!hasSubject (target)) {
            throw wrongTarget;
        }
        if (!source.empty () && !hasSubject (source)) {
            throw wrongSource;
        }
        const auto rollup = header ("Nats-Rollup");
        if (rollup.empty ()) {
            message.setHeaders (setHeader (message.headers, "Nats-Rollup", "sub"));
            checkSize (message);
            checkHeaderSize (message.headers);
        } else if (lowerCase (rollup) != "sub") {
            throw invalidRollup ();
        }
    }
    checkScheduler (message, before);
    return schedule.has_value ();
}

// Clients can store a message and end a schedule with it, both or nothing.
void Stream::checkScheduler (const NewMessage& message, const BatchChanges& before) const {
    const auto invalid = [] {
        return JetStreamError (400, 10212, "message schedules invalid scheduler");
    };
    const auto next      = findHeader (message.headers, SCHEDULE_NEXT);
    const auto scheduler = findHeader (message.headers, SCHEDULER);
    if (next.empty () && scheduler.empty ()) {
        return;
    }
    if (next != ENDS_SCHEDULE || scheduler == message.subject || !isLiteral (scheduler)) {
        throw invalid ();
    }
    if (!_config.allowsSchedules) {
        throw JetStreamError (400, 10188, "message schedules is disabled");
    }
    // None at all is fine.
    if (const auto it = before.subjects.find (scheduler); it != before.subjects.end ()) {
        if (!it->second.isSchedule) {
            throw invalid ();
        }
    } else if (const auto last = _store.findLast (scheduler);
               last && findHeader (last->headers, SCHEDULE).empty ()) {
        throw invalid ();
    }
}

// In the order of nats-server.
void Stream::checkHeaders (NewMessage& message) const {
    const auto header = [&message] (std::string_view name) {
        return findHeader (message.headers, name);
    };
    checkIncrement (message);
    checkName (message.headers);
    // One that is not valid is an error later.
    if (!_config.allowsTtl && readTimeToLive (message.headers).value_or (0) != 0) {
        throw JetStreamError (400, 10166, "per-message TTL is disabled");
    }

    const auto sameSubject = header (SAME_SUBJECT);
    if (const auto expected = header ("Nats-Expected-Last-Subject-Sequence");
        !expected.empty ()) {
        const uint64_t sequence =
        _store.findLastSequence (sameSubject.empty () ? message.subject : sameSubject);
        if (parseSequence (expected) != sequence) {
            throw wrongSequence (sequence);
        }
    } else if (!sameSubject.empty ()) {
        throw missingSequence ();
    }
    if (const auto expected = header ("Nats-Expected-Last-Sequence"); !expected.empty ()) {
        const uint64_t last = _store.state ().lastSequence;
        if (parseSequence (expected) != last) {
            throw wrongSequence (last);
        }
    }
    checkSchedule (message, {});
    if (!header (SOURCE_MARK).empty ()) {
        throw originNotAllowed ();
    }
}

void Stream::checkSize (const NewMessage& message) const {
    if (message.subject.size () > MAX_SUBJECT) {
        throw JetStreamError (400, 10054, "subject size exceeds maximum allowed of 4096");
    }
    if (_config.maxMessageSize >= 0 &&
    message.headers.size () + message.data.size () >
    static_cast<uint64_t> (_config.maxMessageSize)) {
        throw tooLarge ();
    }
}

void Stream::check (Origin origin, NewMessage& message) const {
    requireNotSealed ();
    checkSize (message);
    checkHeaderSize (message.headers);
    // These were for the other stream, which has checked them.
    if (!message.headers.empty () && origin == Origin::Client) {
        checkHeaders (message);
    }
}

void Stream::requireNotSealed () const {
    if (_config.sealed) {
        throw JetStreamError (400, 10109, "invalid operation on sealed stream");
    }
}

std::expected<PublishResult, JetStreamError> Stream::publish (std::string_view subject,
std::string_view headers,
std::string_view data,
Timestamp now,
std::string_view reply) {
    if (const auto fast = canBeFast (reply) ? findFastReply (reply, headers) : std::nullopt) {
        try {
            return publishFast (*fast, reply, { subject, headers, data }, now);
        } catch (const JetStreamError& error) {
            return std::unexpected (error);
        }
    }
    const auto batch =
    headers.empty () ? std::string_view{} : findHeader (headers, BATCH_ID);
    if (batch.empty ()) {
        return insert (Origin::Client, std::nullopt, subject, headers, data, now, now);
    }
    try {
        return publishInBatch (batch, { subject, headers, data }, now);
    } catch (const JetStreamError& error) {
        return std::unexpected (error);
    }
}

bool Stream::endsBatch (std::string_view headers) const {
    return _config.allowsAtomic && !findHeader (headers, "Nats-Batch-Commit").empty () &&
    !findHeader (headers, BATCH_ID).empty ();
}

void Stream::setBatches (std::shared_ptr<SharedBatches> shared, size_t maxPayload) {
    _fastBatches = std::make_unique<FastBatches> (shared, _config.name, !_files);
    _batches    = std::make_unique<OpenBatches> (std::move (shared));
    _maxPayload = maxPayload;
}

PublishResult Stream::publishFast (std::string_view batchReply,
std::string_view reply,
const NewMessage& message,
Timestamp now) {
    requireNotSealed ();
    if (_serverUsage.isExceededBy (0)) {
        throw noResources ();
    }
    checkSize (message);
    if (!_config.allowsFastBatches) {
        throw JetStreamError (400, 10205, "batch publish is disabled");
    }
    const auto fast = FastMessage::read (batchReply);
    if (!fast) {
        throw JetStreamError (400, 10206, "batch publish pattern is invalid");
    }
    _fastBatches->expire (now);
    const auto batch = _fastBatches->open (*fast, now);
    if (!supportsRequiredLevel (message.headers)) {
        _fastBatches->close (batch);
        throw JetStreamError (412, 10185, "JetStream minimum api level required");
    }
    PublishResult result{ .sequence = 0, .isAnswered = true };
    if (!_fastBatches->accept (batch, *fast, reply, _config.noAck)) {
        return result;
    }
    uint64_t duplicate = 0;
    auto stored        = placeFast (message, now, duplicate);
    if (stored) {
        _fastBatches->stored (batch, *fast, reply, stored->sequence);
        result.sequence      = stored->sequence;
        result.republication = std::move (stored->republication);
    } else if (duplicate > 0) {
        _fastBatches->duplicate (batch, *fast, reply, duplicate);
    } else {
        _fastBatches->failed (batch, *fast, reply, stored.error ());
    }
    return result;
}

std::expected<PublishResult, JetStreamError>
Stream::placeFast (const NewMessage& message, Timestamp now, uint64_t& duplicate) {
    if (message.headers.empty ()) {
        // Usually. Then there is not much to check.
        return insert (Origin::Client, std::nullopt, message.subject, "",
        message.data, now, now);
    }
    const std::string headers = removeHeader (message.headers, "Nats-Required-Api-Level");
    NewMessage checked (message.subject, headers, message.data);
    BatchChanges changes{ .isAtomic = false };
    forgetIds (now);
    try {
        checkInBatch (checked, changes);
        const auto lastId = findHeader (checked.headers, LAST_ID);
        if (!lastId.empty () && lastId != _lastId) {
            throw wrongId ();
        }
        if (!_refusal.empty ()) {
            throw JetStreamError (503, 10077, _refusal);
        }
    } catch (const JetStreamError& error) {
        duplicate = changes.duplicate;
        return std::unexpected (error);
    }
    return place (checked, now, now);
}

PublishResult
Stream::publishInBatch (std::string_view id, const NewMessage& message, Timestamp now) {
    requireNotSealed ();
    if (_serverUsage.isExceededBy (0)) {
        throw noResources ();
    }
    if (_accountUsage.isExceededBy (static_cast<int64_t> (
        _store.sizeOf (message.subject, message.headers, message.data)))) {
        throw noAccountResources ();
    }
    checkSize (message);
    if (!_config.allowsAtomic) {
        throw JetStreamError (400, 10174, "atomic publish is disabled");
    }
    _batches->expire (now);
    const auto messages =
    _batches->add (id, message.subject, message.headers, message.data, now);
    return messages ? commit (id, *messages, now) :
                      PublishResult{ .sequence = 0, .isStaged = true };
}

// Checks everything first, so that nothing can fail in the middle.
PublishResult Stream::commit (std::string_view id,
const std::vector<OpenBatches::Message>& messages,
Timestamp now) {
    forgetIds (now);
    // They have views of themselves, so they must stay where they are.
    std::deque<NewMessage> checked;
    BatchChanges changes;
    for (const auto& [subject, headers, data] : messages) {
        checkInBatch (checked.emplace_back (subject, headers, data), changes);
    }
    // Removing old messages needs some room as well.
    prepare (2 * changes.bytes + 1024);
    if (!_refusal.empty ()) {
        throw JetStreamError (503, 10077, _refusal);
    }
    _store.startBatch ();
    uint64_t last = 0;
    for (auto& message : checked) {
        auto result = place (message, now, now);
        if (!result) {
            // Was checked, so it can not happen.
            throw result.error ();
        }
        last = result->sequence;
        if (result->republication) {
            _republications.push_back (std::move (result->republication));
        }
    }
    return { .sequence = last,
        .details       = std::make_unique<std::string> (
        fmt::format (",\"batch\":{},\"count\":{}",
              nlohmann::json (id).dump (-1, ' ', false, nlohmann::json::error_handler_t::replace),
              checked.size ())) };
}

// In the order of nats-server, which is not the one for single messages.
void Stream::checkInBatch (NewMessage& message, BatchChanges& before) const {
    const auto header = [&message] (std::string_view name) {
        return findHeader (message.headers, name);
    };
    message.setHeaders (removeHeader (message.headers, REQUEST_INFO));
    rename (message);
    checkSize (message);
    if (before.isAtomic && !header (LAST_ID).empty ()) {
        throw JetStreamError (400, 10177,
        fmt::format ("atomic publish unsupported header used: {}", LAST_ID));
    }
    checkHeaderSize (message.headers);
    checkIncrement (message);
    checkName (message.headers);
    const auto timeToLive = readTimeToLive (message.headers);
    if (!_config.allowsTtl && timeToLive != 0) {
        throw JetStreamError (400, 10166, "per-message TTL is disabled");
    }
    if (!timeToLive) {
        throw invalidTimeToLive ();
    }
    message.options = { .ignoresLimits = true, .timeToLive = *timeToLive };
    message.id      = header ("Nats-Msg-Id");
    if (const auto known = _ids.find (message.id); !message.id.empty () &&
        (known != _ids.end () || !before.ids.emplace (message.id).second)) {
        before.duplicate = known != _ids.end () ? known->second.sequence : 0;
        throw JetStreamError (400, 10201, "atomic publish batch contains duplicate message id");
    }
    if (!header (SOURCE_MARK).empty ()) {
        throw originNotAllowed ();
    }
    if (_config.allowsCounter) {
        const auto it = before.counters.find (message.subject);
        auto last =
        it == before.counters.end () ? std::nullopt : std::optional (it->second);
        count (message, last);
        before.counters.insert_or_assign (std::string (message.subject), std::move (*last));
        checkHeaderSize (message.headers);
    }

    if (const auto expected = header ("Nats-Expected-Last-Sequence"); !expected.empty ()) {
        const uint64_t last = _store.state ().lastSequence + before.count;
        if (parseSequence (expected) != last) {
            throw wrongSequence (last);
        }
        if (before.count > 0) {
            throw wrongSequenceInBatch ();
        }
    }
    const auto sameSubject = header (SAME_SUBJECT);
    if (const auto expected = header ("Nats-Expected-Last-Subject-Sequence");
        !expected.empty ()) {
        const auto subject = sameSubject.empty () ? message.subject : sameSubject;
        if (before.subjects.contains (subject)) {
            throw wrongSequenceInBatch ();
        }
        const uint64_t last = _store.findLastSequence (subject);
        if (parseSequence (expected) != last) {
            throw wrongSequence (last);
        }
    } else if (!sameSubject.empty ()) {
        throw missingSequence ();
    }
    const bool isSchedule = checkSchedule (message, before);
    message.rollup        = readRollup (Origin::Client, message.headers);
    if (message.rollup == Rollup::Subject && before.subjects.contains (message.subject)) {
        throw JetStreamError (500, 10111, "batch rollup sub invalid");
    }
    if (message.rollup == Rollup::All && before.count > 0) {
        throw JetStreamError (500, 10111, "batch rollup all invalid");
    }
    raiseTimeToLive (message);
    // The headers can be others now.
    message.id = header ("Nats-Msg-Id");

    const uint64_t size =
    _store.sizeOf (message.subject, message.headers, message.data);
    if (_store.isTooLarge (size)) {
        throw refusal (MessageStore::Error::TooLarge);
    }
    before.count++;
    auto& ofSubject =
    before.subjects.try_emplace (std::string (message.subject)).first->second;
    ofSubject.isSchedule = isSchedule;
    if (isUnwanted (message.subject)) {
        // Needs no room.
        return;
    }
    ofSubject.messages++;
    before.messages++;
    before.bytes += size;
    if (_accountUsage.isExceededBy (static_cast<int64_t> (before.bytes))) {
        throw noAccountResources ();
    }
    if (const auto error = _store.checkBatch (before.messages, before.bytes,
        message.subject, ofSubject.messages, message.rollup != Rollup::None)) {
        throw refusal (*error);
    }
}

void Stream::count (NewMessage& message, std::optional<Counter>& last) const {
    const auto increment = findHeader (message.headers, INCREMENT);
    if (increment.empty ()) {
        throw JetStreamError (400, 10169, "message counter increment is missing");
    }
    const auto number = Integer::parse (increment);
    if (!number) {
        throw JetStreamError (400, 10171, "message counter increment is invalid");
    }
    if (!last) {
        const auto before = _store.findLast (message.subject);
        last = before ? Counter::read (before->headers, before->data) : Counter{};
    }
    // Only from another stream, which has counted it already.
    if (const auto mark = findHeader (message.headers, SOURCE_MARK); !mark.empty ()) {
        const auto more = last->update (mark, message.subject, message.data);
        message.setHeaders (setHeader (message.headers, INCREMENT, more.toString ()));
    } else {
        last->total = last->total + *number;
    }
    if (!last->sources.empty ()) {
        message.setHeaders (setHeader (
        message.headers, "Nats-Counter-Sources", last->describeSources ()));
    }
    message.setData (last->data ());
    message.details =
    std::make_unique<std::string> (",\"val\":\"" + last->total.toString () + "\"");
    if (message.headers.size () + message.data.size () > _maxPayload) {
        throw tooLarge ();
    }
    checkSize (message);
}

std::expected<PublishResult, JetStreamError>
Stream::mirror (const StoredMessage& message, Timestamp now) {
    if (message.sequence <= _store.state ().lastSequence) {
        // A client has purged the mirror up to a number that comes later.
        return PublishResult{ message.sequence, true };
    }
    return insert (Origin::Mirror, message.sequence, message.subject,
    withoutExpectations (message.headers), message.data, message.time, now);
}

void Stream::skipMirrored (uint64_t last) {
    if (last > _store.state ().lastSequence) {
        _store.leaveGap (last);
    }
}

std::expected<PublishResult, JetStreamError> Stream::source (std::string_view indexName,
SourcePosition position,
std::string_view originalSubject,
std::string_view subject,
std::string_view headers,
std::string_view data,
Timestamp now) {
    std::string marked = withoutExpectations (headers);
    // The source can have sources itself.
    if (marked.contains (SOURCE_MARK)) {
        marked = removeHeadersWith (marked, fmt::format ("{}:", SOURCE_MARK));
    }
    if (marked.empty ()) {
        marked = "NATS/1.0\r\n";
    } else {
        marked.resize (marked.size () - 2);
    }
    addHeader (marked, SOURCE_MARK,
    makeSourceMark (indexName, position.sequence, originalSubject, position.identity));
    marked += "\r\n";
    auto result = insert (Origin::Source, std::nullopt, subject, marked, data, now, now);
    if (result) {
        setSourcePosition (indexName, std::move (position));
    }
    return result;
}

void Stream::rename (NewMessage& message) const {
    if (!_transform) {
        return;
    }
    // Others keep their subject.
    if (const auto& source = _config.subjectTransform->source;
        source.empty () || matchesPattern (message.subject, source)) {
        message.setSubject (_transform->apply (message.subject, MAX_SUBJECT));
    }
}

std::expected<PublishResult, JetStreamError> Stream::insert (Origin origin,
std::optional<uint64_t> sequence,
std::string_view subject,
std::string_view headers,
std::string_view data,
Timestamp time,
Timestamp now) {
    NewMessage message (subject, headers, data);
    // Requests from other accounts have it, but it is not a part of the message.
    if (!headers.empty () && headers.contains (REQUEST_INFO)) {
        message.setHeaders (removeHeader (headers, REQUEST_INFO));
    }
    if (_transform) {
        rename (message);
    }
    try {
        check (origin, message);
        if (!message.headers.empty ()) {
            message.id = findHeader (message.headers, "Nats-Msg-Id");
            forgetIds (now);
            if (const auto known = _ids.find (message.id); !message.id.empty () &&
                known != _ids.end () && origin != Origin::Mirror) {
                return PublishResult{ known->second.sequence, true };
            }
            const auto lastId = findHeader (message.headers, LAST_ID);
            if (!lastId.empty () && lastId != _lastId && origin == Origin::Client) {
                throw wrongId ();
            }
            message.rollup = readRollup (origin, message.headers);
        }
        if (_config.allowsCounter) {
            std::optional<Counter> last;
            count (message, last);
            checkHeaderSize (message.headers);
            // The headers can be others now.
            message.id = findHeader (message.headers, "Nats-Msg-Id");
        }
        if (_serverUsage.isExceededBy (0)) {
            throw noResources ();
        }
        if (!_refusal.empty ()) {
            throw JetStreamError (503, 10077, _refusal);
        }
        // Like in nats-server, nobody checks the room and the TTL of a message
        // that nobody wants.
        if (!isUnwanted (message.subject)) {
            if (_accountUsage.isExceededBy (static_cast<int64_t> (
                _store.sizeOf (message.subject, message.headers, message.data)))) {
                throw noAccountResources ();
            }
            const auto timeToLive = origin == Origin::Client || _config.allowsTtl ?
            readTimeToLive (message.headers) :
            0;
            if (!timeToLive) {
                throw invalidTimeToLive ();
            }
            if (*timeToLive != 0) {
                message.options.timeToLive = *timeToLive;
                raiseTimeToLive (message);
            }
        }
    } catch (const JetStreamError& error) {
        return std::unexpected (error);
    }
    if (sequence) {
        skipMirrored (*sequence - 1);
    }
    return place (message, time, now);
}

// Otherwise it could end before a marker that is already there.
void Stream::raiseTimeToLive (NewMessage& message) const {
    const int64_t shortest = _config.deleteMarkerTtl / SECOND;
    int32_t& seconds       = message.options.timeToLive;
    if (seconds <= 0 || seconds >= shortest || _config.maxMessagesPerSubject == 1) {
        return;
    }
    seconds = static_cast<int32_t> (std::min<int64_t> (shortest, INT32_MAX));
    std::string headers = removeHeader (message.headers, TTL);
    message.setHeaders (setHeader (headers, TTL, std::to_string (seconds)));
    message.id = findHeader (message.headers, "Nats-Msg-Id");
}

std::expected<PublishResult, JetStreamError>
Stream::place (NewMessage& message, Timestamp time, Timestamp now) {
    // Nobody will ever ask for it, but the publisher does not notice that.
    // Needs no room, so also a full stream takes it, like in nats-server.
    if (isUnwanted (message.subject)) {
        const uint64_t skipped = skip (message.subject, time, message.rollup);
        endSchedule (message, skipped);
        remember (message.id, skipped, now);
        return PublishResult{ skipped };
    }
    auto result = add (message.subject, message.headers, message.data, time,
    message.rollup, message.options);
    if (!result) {
        return std::unexpected (refusal (result.error ()));
    }
    if (_config.allowsSchedules) {
        track (message.subject, message.headers, result->sequence, time, now);
    }
    endSchedule (message, result->sequence);
    remember (message.id, result->sequence, now);
    result->details = std::move (message.details);
    return std::move (*result);
}

// Like in nats-server, also when the message comes from another stream.
void Stream::endSchedule (const NewMessage& message, uint64_t sequence) {
    if (message.headers.empty () || !_config.allowsRollup || _config.denyPurge ||
    findHeader (message.headers, SCHEDULE_NEXT) != ENDS_SCHEDULE) {
        return;
    }
    if (const auto ended = findHeader (message.headers, SCHEDULER); !ended.empty ()) {
        _store.replaceOlder (ended, sequence);
        _schedules.remove (ended);
        reportUsage ();
    }
}

void Stream::track (std::string_view subject,
std::string_view headers,
uint64_t sequence,
Timestamp time,
Timestamp now) {
    std::optional<Timestamp> next;
    try {
        if (const auto schedule = Schedule::read (headers)) {
            next = schedule->next (time, now);
        }
    } catch (const JetStreamError&) {
        // From another stream that knows more.
    }
    if (!next) {
        // Anything else takes the place of a schedule.
        _schedules.remove (subject);
        return;
    }
    _schedules.set (subject, { sequence, *next });
    _schedules.trim ([this] (std::string_view name, uint64_t last) {
        return _store.findLastSequence (name) == last;
    });
}

void Stream::runSchedules (Timestamp now) {
    const auto isDue = [this, now] {
        const auto* first = _schedules.first ();
        return first && first->second.time <= now;
    };
    if (_config.sealed || now < _scheduleAt) {
        return;
    }
    // The rest comes a moment later, so that others can use the thread.
    constexpr uint64_t CHUNK = 1024 * 1024;
    for (uint64_t size = 0; size < CHUNK && isDue ();) {
        // Some need no room at all, but all need time.
        constexpr uint64_t LEAST = 64;
        size += std::max (LEAST, runSchedule (*_schedules.first (), now, size));
    }
}

uint64_t Stream::runSchedule (const PendingSchedules::Entries::value_type& due,
Timestamp now,
uint64_t others) {
    const std::string subject            = due.first;
    const auto [sequence, time, wasSent] = due.second;
    // It can be gone, or something else is there now.
    auto message =
    _store.findLastSequence (subject) == sequence ? _store.find (sequence) : std::nullopt;
    std::optional<Schedule> schedule;
    if (message) {
        schedule = Schedule::read (message->headers);
    }
    if (!schedule) {
        _schedules.remove (subject);
        return 0;
    }
    const std::string settings (message->headers);
    if (const auto source = findHeader (settings, SCHEDULE_SOURCE); !source.empty ()) {
        // Otherwise the schedule has the content itself.
        if (const auto other = _store.findLast (source)) {
            message = other;
        } else {
            message = _store.find (sequence);
        }
    }
    const auto next = schedule->repeats () ? schedule->next (time, now) : std::nullopt;
    // For the schedule, and what could refuse the message.
    std::string headers = removeHeadersWith (message->headers, SCHEDULE);
    headers             = removeHeadersWith (headers, "Nats-Expected-");
    for (const char* name : { "Nats-Msg-Id", TTL, "Nats-Rollup" }) {
        headers = removeHeader (headers, name);
    }
    headers = setHeader (headers, SCHEDULER, subject);
    headers = setHeader (headers, SCHEDULE_NEXT, next ? schedule->format (*next) : ENDS_SCHEDULE);
    if (const auto value = findHeader (settings, SCHEDULE_TTL); !value.empty ()) {
        headers = setHeader (headers, TTL, value);
    }
    if (const auto value = findHeader (settings, SCHEDULE_ROLLUP); !value.empty ()) {
        headers = setHeader (headers, "Nats-Rollup", value);
    }
    const std::string data (message->data);
    const std::string target (findHeader (settings, SCHEDULE_TARGET));
    const uint64_t size = _store.sizeOf (target, headers, data);
    prepare (2 * (others + size) + 4096);
    auto result =
    insert (Origin::Schedule, std::nullopt, target, headers, data, now, now);
    if (!result) {
        const auto& error = result.error ();
        // Too large, for example. The next time can be better.
        if (error.code == tooLarge ().code || error.code == invalidTimeToLive ().code) {
            spdlog::warn (
            "stream {} can not store a message from the schedule {}: {}",
            _config.name, subject, error.what ());
        } else {
            // There can be room later. Until then, it must not stop others.
            _schedules.set (subject, { sequence, now + SECOND, wasSent });
            return 0;
        }
    } else if (result->republication) {
        _republications.push_back (std::move (result->republication));
    }
    if (next) {
        _schedules.set (subject, { sequence, *next, true });
    } else {
        _schedules.remove (subject);
    }
    return size;
}

Stream::Rollup Stream::readRollup (Origin origin, std::string_view headers) const {
    const std::string value = lowerCase (findHeader (headers, "Nats-Rollup"));
    if (value.empty ()) {
        return Rollup::None;
    }
    if (!_config.allowsRollup || _config.denyPurge) {
        // For others, it has worked already.
        if (origin != Origin::Client) {
            return Rollup::None;
        }
        throw JetStreamError (500, 10111, "rollup not permitted");
    }
    if (value != "sub" && value != "all") {
        throw JetStreamError (
        500, 10111, "rollup value invalid: " + nlohmann::json (value).dump ());
    }
    return value == "sub" ? Rollup::Subject : Rollup::All;
}

void Stream::rollUp (Rollup rollup, std::string_view subject, uint64_t sequence) {
    if (rollup != Rollup::None) {
        _store.replaceOlder (
        rollup == Rollup::Subject ? std::optional (subject) : std::nullopt, sequence);
    }
}

std::expected<PublishResult, MessageStore::Error> Stream::add (std::string_view subject,
std::string_view headers,
std::string_view data,
Timestamp now,
Rollup rollup,
const MessageStore::Options& options) {
    const uint64_t previous = _republish ? _store.findLastSequence (subject) : 0;
    const auto sequence = _store.store (subject, headers, data, now,
    { options.ignoresLimits, rollup != Rollup::None, options.timeToLive });
    if (!sequence) {
        return std::unexpected (sequence.error ());
    }
    rollUp (rollup, subject, *sequence);
    reportUsage ();
    PublishResult result{ *sequence };
    if (_republish) {
        result.republication =
        makeRepublication ({ *sequence, now, subject, headers, data }, previous);
    }
    return result;
}

uint64_t Stream::skip (std::string_view subject, Timestamp now, Rollup rollup) {
    const uint64_t sequence = _store.skip (now);
    rollUp (rollup, subject, sequence);
    reportUsage ();
    return sequence;
}

void Stream::remember (std::string_view id, uint64_t sequence, Timestamp now) {
    _lastId = id;
    if (!id.empty () && _config.duplicateWindow > 0) {
        _ids.insert_or_assign (std::string (id), KnownId{ sequence, now });
        _idTimes.push_back ({ std::string (id), now });
    }
}

std::unique_ptr<Republication>
Stream::makeRepublication (const StoredMessage& message, uint64_t previous) const {
    if (!matchesPattern (message.subject, _config.republish->source)) {
        return nullptr;
    }
    auto result     = std::make_unique<Republication> ();
    result->subject = _republish->apply (message.subject, MAX_SUBJECT);
    if (result->subject.size () > MAX_SUBJECT ||
    !isPublishSubject (result->subject) || isReservedDestination (result->subject)) {
        return nullptr;
    }
    auto& content = result->content;
    content       = addOrigin (message.headers, _config.name, message.subject,
          message.sequence, message.time);
    addHeader (content, "Nats-Last-Sequence", previous);
    const bool headersOnly = _config.republish->headersOnly;
    if (headersOnly) {
        addHeader (content, "Nats-Msg-Size", message.data.size ());
    }
    content += "\r\n";
    result->headerSize = content.size ();
    content += headersOnly ? "" : message.data;
    return result;
}

void Stream::forgetIds (Timestamp now) {
    while (!_idTimes.empty () && now - _idTimes.front ().time >= _config.duplicateWindow) {
        _ids.erase (_idTimes.front ().id);
        _idTimes.pop_front ();
    }
}

void Stream::configure (StreamConfig config, Timestamp now) {
    const bool startsSchedules = config.allowsSchedules && !_config.allowsSchedules;
    if (_files) {
        try {
            // Otherwise a restart would use the new settings anyway.
            if (!save (_files->directory, { config, _created, _seed })) {
                spdlog::error ("can not sync {}: {}",
                _files->directory.string (), lastError ());
            }
        } catch (const std::system_error& error) {
            throw JetStreamError (500, 10069, errorText (error.code ()));
        }
    }
    _config = std::move (config);
    if (!_config.allowsAtomic) {
        _batches->clear ();
    }
    if (!_config.allowsFastBatches) {
        _fastBatches->clear ();
    }
    readTransforms ();
    if (auto* log = _store.log ()) {
        log->setFileSize (fileSize (_config));
    }
    _store.configure (_config);
    if (startsSchedules) {
        // A mirror can have some from its origin.
        _store.visitWithHeaders (0, [this, now] (const StoredMessage& message) {
            track (message.subject, message.headers, message.sequence, message.time, now);
        });
    }
    expire (now);
    reportUsage ();
    // When that fails, the limits do it again after a restart.
    std::ignore = flush ();
}

uint64_t Stream::purge (const PurgeRequest& request) {
    if (_config.sealed) {
        throw JetStreamError (400, 10109, "invalid operation on sealed stream");
    }
    if (_config.denyPurge) {
        throw JetStreamError (500, 10110, "stream purge not permitted");
    }
    const uint64_t purged =
    _store.purge (request.filter, request.sequence, request.keep);
    reportUsage ();
    requireFlush (10110);
    return purged;
}

void Stream::remove (uint64_t sequence, bool wipe) {
    if (_config.sealed) {
        throw JetStreamError (400, 10109, "invalid operation on sealed stream");
    }
    if (_config.denyDelete) {
        throw JetStreamError (500, 10057, "message delete not permitted");
    }
    const auto location = _store.locate (sequence);
    if (!_store.remove (sequence)) {
        // nats-server has other errors for files.
        const auto state = _store.state ();
        if (_files &&
        (state.messages == 0 || sequence < state.firstSequence ||
        sequence > state.lastSequence)) {
            throw JetStreamError::noSuchMessage (500, 10057,
            sequence <= state.lastSequence ? "no message found" : "stream store EOF");
        }
        throw JetStreamError::noSuchMessage (
        400, 10043, fmt::format ("sequence {} not found", sequence));
    }
    reportUsage ();
    requireFlush (10057);
    if (wipe && location &&
    !_store.log ()->wipe (sequence, location->place, location->size)) {
        throw JetStreamError (500, 10057, _store.log ()->error ());
    }
}

void Stream::release (std::span<const uint64_t> sequences) {
    for (const uint64_t sequence : sequences) {
        _store.remove (sequence);
    }
    reportUsage ();
    std::ignore = flush ();
}

void Stream::releaseAll () {
    _store.purge ("", 0, 0);
    reportUsage ();
    std::ignore = flush ();
}

StoredMessage Stream::get (const GetRequest& request) const {
    const uint64_t sequence =
    request.since ? _store.sequenceAt (*request.since) : request.sequence;
    const auto message = !request.nextFor.empty () ?
    _store.findNext (request.nextFor, sequence) :
    !request.lastFor.empty () ? _store.findLast (request.lastFor) :
                                _store.find (sequence);
    if (!message) {
        throw JetStreamError (404, 10037, "no message found");
    }
    return *message;
}

void Stream::startRestore (uint64_t firstSequence) {
    // A stream can say itself where it starts.
    if (firstSequence < _store.state ().firstSequence) {
        throw JetStreamError (500, 10062,
        fmt::format (
        "restore failed: the stream starts at {}, but the backup at {}",
        _store.state ().firstSequence, firstSequence));
    }
    // One that was never used says 0. It starts at 1 then, like in nats-server.
    _store.startAt (std::max<uint64_t> (1, firstSequence));
}

void Stream::restore (const StoredMessage& message) {
    const uint64_t size =
    _store.sizeOf (message.subject, message.headers, message.data);
    if (_serverUsage.isExceededBy (static_cast<int64_t> (size)) ||
    _accountUsage.isExceededBy (static_cast<int64_t> (size))) {
        throw _files ? JetStreamError::noStorage () : JetStreamError::noMemory ();
    }
    if (_files && size > _room) {
        requireFlush (10062);
        _room = std::max<uint64_t> (size, 1024 * 1024);
        prepare (_room);
        if (!_refusal.empty ()) {
            throw JetStreamError (500, 10062, "restore failed: " + _refusal);
        }
    }
    const auto timeToLive = readTimeToLive (message.headers);
    if (!timeToLive) {
        throw JetStreamError (500, 10062, "restore failed: invalid per-message TTL");
    }
    if (*timeToLive > 0 && after (message.time, *timeToLive * SECOND) < currentTime ()) {
        _store.skipTo (message.sequence + 1);
        return;
    }
    _room -= _files ? size : 0;
    _store.skipTo (message.sequence);
    if (!_store.store (message.subject, message.headers, message.data,
        message.time, { .ignoresLimits = true, .timeToLive = *timeToLive })) {
        throw JetStreamError (500, 10062, "restore failed: message too large");
    }
    if (_config.allowsSchedules) {
        track (message.subject, message.headers, message.sequence, message.time,
        currentTime ());
    }
    reportUsage ();
}

void Stream::finishRestore (uint64_t lastSequence, std::optional<Timestamp> lastTime, Timestamp now) {
    const auto state = _store.state ();
    if (state.lastSequence < lastSequence) {
        _store.skipTo (lastSequence + 1);
    }
    // Otherwise the last message says that.
    if (lastTime && (state.lastSequence < lastSequence || state.messages == 0)) {
        _store.setLastTime (*lastTime);
    }
    if (auto* log = _store.log (); log && !log->saveState ()) {
        throw JetStreamError (500, 10062, "restore failed: " + log->error ());
    }
    requireFlush (10062);
    loadIds (now);
    loadPositions ({}, 0);
}

void Stream::finishSync () {
    if (auto* log = _store.log (); log && !log->syncNow ()) {
        throw JetStreamError (500, 10062, "restore failed: " + log->error ());
    }
}

void Stream::placeFiles (const std::filesystem::path& target) {
    createParent (target);
    if (std::filesystem::exists (target)) {
        throw std::system_error (
        std::make_error_code (std::errc::file_exists), target.string ());
    }
    std::filesystem::rename (_files->directory, target);
    if (!syncDirectory (target.parent_path ())) {
        spdlog::error ("can not sync {}: {}", target.string (), lastError ());
    }
    _files->directory = target;
    _store.log ()->setDirectory (target);
    _consumerLog->setDirectory (target);
}

std::optional<Timestamp> Stream::expire (Timestamp now) {
    forgetIds (now);
    std::optional<Timestamp> next;
    if (!_idTimes.empty ()) {
        next = after (_idTimes.front ().time, _config.duplicateWindow);
    }
    // Trying again at once would not help.
    _expireAt = removeExpired (now) ? 0 : now + SECOND;
    if (const auto expiry = _store.nextExpiry (_config.maxAge)) {
        next = std::min (next.value_or (INT64_MAX), std::max (_expireAt, *expiry));
    }
    _batches->expire (now);
    _fastBatches->expire (now);
    for (const Timestamp time :
    { _batches->nextExpiry (), _fastBatches->nextExpiry (), nextSchedule () }) {
        if (time < INT64_MAX) {
            next = std::min (next.value_or (INT64_MAX), time);
        }
    }
    return next;
}

Timestamp Stream::nextExpiry () {
    return std::min ({ _batches->nextExpiry (), _fastBatches->nextExpiry (), nextSchedule (),
    std::max (_expireAt, _store.nextExpiry (_config.maxAge).value_or (INT64_MAX)) });
}

Timestamp Stream::nextSchedule () const {
    const auto* first = _schedules.first ();
    return first && !_config.sealed ? std::max (_scheduleAt, first->second.time) : INT64_MAX;
}

bool Stream::removeExpired (Timestamp now) {
    if (!_store.findExpired (now, _config.maxAge)) {
        return true;
    }
    if (_config.deleteMarkerTtl == 0 || _config.sealed) {
        _store.expire (now, _config.maxAge);
        reportUsage ();
        // When that fails, the next one does it.
        std::ignore = flush ();
        return true;
    }
    // The rest comes a moment later, so that others can use the thread.
    constexpr uint64_t CHUNK = 1024 * 1024;
    prepare (2 * CHUNK);
    if (!_refusal.empty ()) {
        return false;
    }
    std::optional<uint64_t> sequence;
    for (uint64_t size = 0;
         size < CHUNK && (sequence = _store.findExpired (now, _config.maxAge));) {
        size += replaceByMarker (*sequence, now);
    }
    reportUsage ();
    return !flush ();
}

uint64_t Stream::replaceByMarker (uint64_t sequence, Timestamp now) {
    const auto message = _store.isOnlyOne (sequence) ? _store.find (sequence) : std::nullopt;
    // The end of a marker needs no other one.
    if (!message || !findHeader (message->headers, "Nats-Marker-Reason").empty () ||
    findHeader (message->headers, "KV-Operation") == "PURGE") {
        _store.remove (sequence);
        return 0;
    }
    const std::string subject (message->subject);
    _lastId.clear ();
    if (isUnwanted (subject)) {
        skip (subject, now, Rollup::Subject);
        return 0;
    }
    const int64_t seconds = _config.deleteMarkerTtl / SECOND;
    std::string headers   = "NATS/1.0\r\n";
    addHeader (headers, "Nats-Marker-Reason", "MaxAge");
    addHeader (headers, "Nats-TTL", formatDuration (seconds * SECOND));
    addHeader (headers, "Nats-Rollup", "sub");
    headers += "\r\n";
    // Takes the place of another one, so it is never too much.
    auto marker = add (subject, headers, "", now, Rollup::Subject,
    { .ignoresLimits = true, .timeToLive = readTimeToLive (headers).value_or (0) });
    if (marker && marker->republication) {
        _republications.push_back (std::move (marker->republication));
    }
    return _store.sizeOf (subject, headers, "");
}

nlohmann::json Stream::info (bool serverMetadata, Timestamp now) const {
    const auto state = _store.state ();
    nlohmann::json j{
        { "config", toJson (_config, serverMetadata) },
        { "created", formatTime (_created) },
        { "ts", formatTime (now) },
        { "state",
        { { "messages", state.messages }, { "bytes", state.bytes },
        { "first_seq", state.firstSequence },
        { "first_ts", state.firstTime ? formatTime (*state.firstTime) : NO_TIME },
        { "last_seq", state.lastSequence },
        { "last_ts", state.lastTime ? formatTime (*state.lastTime) : NO_TIME },
        { "consumer_count", consumerCount } } },
    };
    if (state.subjects > 0) {
        j["state"]["num_subjects"] = state.subjects;
        const uint64_t deleted =
        state.lastSequence - state.firstSequence + 1 - state.messages;
        if (deleted > 0) {
            j["state"]["num_deleted"] = deleted;
        }
    }
    describeSources (j);
    return j;
}

nlohmann::json Stream::info (const InfoRequest& request, Timestamp now) const {
    nlohmann::json j = info (true, now);
    if (request.deletedDetails && j["state"].contains ("num_deleted")) {
        j["state"]["deleted"] = _store.deleted ();
    }
    j["total"] = j["offset"] = j["limit"] = 0;
    if (request.subjectsFilter.empty ()) {
        return j;
    }
    const auto counts = _store.countSubjects (request.subjectsFilter);
    if (counts.empty ()) {
        return j;
    }
    const uint64_t offset = std::min<uint64_t> (request.offset, counts.size ());
    j["total"]            = counts.size ();
    j["offset"]           = request.offset;
    j["limit"]            = MAX_SUBJECTS;
    auto selected         = nlohmann::json::object ();
    for (auto it = std::next (counts.begin (), static_cast<ptrdiff_t> (offset));
         it != counts.end () && selected.size () < MAX_SUBJECTS; ++it) {
        selected[it->first] = it->second;
    }
    if (!selected.empty ()) {
        j["state"]["subjects"] = std::move (selected);
    }
    return j;
}

} // namespace stanxx
