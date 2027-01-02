#include "stream.h"
#include "checksum.h"
#include "duration.h"
#include "file.h"
#include "message_headers.h"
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
        files->syncAlways, files->background };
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
  _accountUsage (account), _serverUsage (server) {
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
    // Must not run without something that it was made for.
    if (!result.config.unsupported.empty ()) {
        throw std::runtime_error (path.string () +
        " needs something that is not supported: " + result.config.unsupported.front ());
    }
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
    const auto failed = _store.flush ();
    for (auto* entry : std::exchange (_changedPositions, {})) {
        auto& [current, flushed, isChanged] = entry->second;
        (failed ? current : flushed)        = failed ? flushed : current;
        isChanged                           = false;
    }
    if (!failed) {
        _flushedId = _lastId;
        return std::nullopt;
    }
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
    return Failure{ *failed, JetStreamError (503, 10077, _store.log ()->error ()) };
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

constexpr const char* BATCH_ID  = "Nats-Batch-Id";
constexpr const char* INCREMENT = "Nats-Incr";
constexpr const char* SAME_SUBJECT =
"Nats-Expected-Last-Subject-Sequence-Subject";
constexpr const char* REQUEST_INFO = "Nats-Request-Info";
constexpr const char* TTL          = "Nats-TTL";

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

// Everything that would need features which are not there.
void Stream::checkUnsupported (const NewMessage& message) {
    const auto header = [&message] (std::string_view name) {
        return findHeader (message.headers, name);
    };
    const auto next = header ("Nats-Schedule-Next"), scheduler = header ("Nats-Scheduler");
    if (header ("Nats-Schedule").empty () && (!next.empty () || !scheduler.empty ()) &&
    (next != "purge" || scheduler == message.subject || !isPublishSubject (scheduler))) {
        throw JetStreamError (400, 10212, "message schedules invalid scheduler");
    }
    if (!header ("Nats-Schedule").empty () || !next.empty ()) {
        throw JetStreamError (400, 10188, "message schedules is disabled");
    }
}

// In the order of nats-server.
void Stream::checkHeaders (const NewMessage& message) const {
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
    checkUnsupported (message);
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

void Stream::check (Origin origin, const NewMessage& message) const {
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
Timestamp now) {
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
    _batches    = std::make_unique<OpenBatches> (std::move (shared));
    _maxPayload = maxPayload;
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
    if (constexpr const char* LAST_ID = "Nats-Expected-Last-Msg-Id";
        !header (LAST_ID).empty ()) {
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
    if (!message.id.empty () &&
    (_ids.contains (message.id) || !before.ids.emplace (message.id).second)) {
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
    checkUnsupported (message);
    message.rollup = readRollup (Origin::Client, message.headers);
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
    uint64_t& ofSubject =
    before.subjects.try_emplace (std::string (message.subject)).first->second;
    if (isUnwanted (message.subject)) {
        // Needs no room.
        return;
    }
    ofSubject++;
    before.messages++;
    before.bytes += size;
    if (_accountUsage.isExceededBy (static_cast<int64_t> (before.bytes))) {
        throw noAccountResources ();
    }
    if (const auto error = _store.checkBatch (before.messages, before.bytes,
        message.subject, ofSubject, message.rollup != Rollup::None)) {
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
            const auto lastId = findHeader (message.headers, "Nats-Expected-Last-Msg-Id");
            if (!lastId.empty () && lastId != _lastId && origin == Origin::Client) {
                throw JetStreamError (400, 10070, "wrong last msg ID: " + _lastId);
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
        remember (message.id, skipped, now);
        return PublishResult{ skipped };
    }
    auto result = add (message.subject, message.headers, message.data, time,
    message.rollup, message.options);
    if (!result) {
        return std::unexpected (refusal (result.error ()));
    }
    remember (message.id, result->sequence, now);
    result->details = std::move (message.details);
    return std::move (*result);
}

Stream::Rollup Stream::readRollup (Origin origin, std::string_view headers) const {
    std::string value (findHeader (headers, "Nats-Rollup"));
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
    std::ranges::transform (value, value.begin (),
    [] (unsigned char c) { return static_cast<char> (std::tolower (c)); });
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
    readTransforms ();
    if (auto* log = _store.log ()) {
        log->setFileSize (fileSize (_config));
    }
    _store.configure (_config);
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
    if (const Timestamp end = _batches->nextExpiry (); end < INT64_MAX) {
        next = std::min (next.value_or (INT64_MAX), end);
    }
    return next;
}

Timestamp Stream::nextExpiry () {
    return std::min (_batches->nextExpiry (),
    std::max (_expireAt, _store.nextExpiry (_config.maxAge).value_or (INT64_MAX)));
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
