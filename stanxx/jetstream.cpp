#include "jetstream.h"
#include "checksum.h"
#include "file.h"
#include "internal_message.h"
#include "json_object.h"
#include "message_headers.h"
#include "publisher.h"
#include "subject_set.h"
#include <algorithm>
#include <charconv>
#include <fmt/format.h>
#include <map>
#include <mutex>
#include <random>
#include <shared_mutex>
#include <spdlog/spdlog.h>
#include <thread>
#include <unistd.h>
#include <unordered_map>
#include <unordered_set>
#include <utility>

namespace stanxx {

namespace {

using nlohmann::json;

constexpr std::string_view API        = "$JS.API.";
constexpr std::string_view STREAM_API = "STREAM.";
constexpr const char* API_TYPE        = "io.nats.jetstream.api.v1.";
constexpr const char* STREAM_ADVISORY = "$JS.EVENT.ADVISORY.STREAM.";
constexpr const char* API_ADVISORY    = "$JS.EVENT.ADVISORY.API";
constexpr int64_t NAMES_LIMIT         = 1024;
constexpr int64_t LIST_LIMIT          = 256;
constexpr const char* NOT_YET         = "not supported by this server yet";

// Clients can send any bytes as a subject.
std::string toText (const json& j) {
    return j.dump (-1, ' ', false, json::error_handler_t::replace);
}

std::string toBase64 (std::string_view data) {
    static constexpr std::string_view DIGITS =
    "ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789+/";
    std::string result;
    result.reserve ((data.size () + 2) / 3 * 4);
    for (size_t i = 0; i < data.size (); i += 3) {
        const auto part = data.substr (i, 3);
        uint32_t bits   = 0;
        for (size_t j = 0; j < 3; j++) {
            bits = bits << 8 | (j < part.size () ? static_cast<uint8_t> (part[j]) : 0);
        }
        for (size_t j = 0; j < 4; j++) {
            result += j <= part.size () ? DIGITS[bits >> (18 - 6 * j) & 63] : '=';
        }
    }
    return result;
}

// Like the ids that nats-server gives its events.
std::string randomId () {
    static thread_local std::mt19937_64 random{ std::random_device{}() };
    std::string result (22, ' ');
    for (char& c : result) {
        c = "0123456789ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz"[random () % 62];
    }
    return result;
}

json makeEvent (const char* type) {
    return { { "type", std::string ("io.nats.jetstream.advisory.v1.") + type },
        { "id", randomId () }, { "timestamp", formatTime (currentTime ()) } };
}

// Nothing or an empty object.
bool isEmptyRequest (std::string_view body) {
    if (body.empty ()) {
        return true;
    }
    const json parsed = json::parse (body, nullptr, false);
    return parsed.is_object () && parsed.empty ();
}

// For some requests everything else is the same as nothing.
std::string_view onlyJson (std::string_view body) {
    const size_t start = body.find_first_not_of (" \t\r\n");
    return start != std::string_view::npos && (body[start] == '{' || body[start] == '[') ?
    body :
    std::string_view ();
}

// The name of an account or stream as the name of a directory.
std::string toFileName (std::string_view name) {
    constexpr size_t MAX_SIZE = 200;
    std::string result;
    for (const char c : name) {
        const bool isPlain = (c >= 'a' && c <= 'z') || (c >= 'A' && c <= 'Z') ||
        (c >= '0' && c <= '9') || c == '-' || c == '_' || c == '$';
        result += isPlain ? std::string (1, c) :
                            fmt::format ("%{:02X}", static_cast<unsigned char> (c));
    }
    // The real name is in the files.
    return result.size () <= MAX_SIZE ?
    result :
    fmt::format ("{}~{:016x}", result.substr (0, MAX_SIZE), checksum (0, name));
}

// Directories with this in front are no longer needed.
constexpr std::string_view DELETED = "~deleted-";

void requireNoMirrorDirect (const StreamConfig& config) {
    if (config.mirrorDirectWithoutMirror) {
        throw JetStreamError::invalidConfig (
        "stream has no mirror but does have mirror direct");
    }
}

std::optional<Timestamp> readTime (JsonObject& fields, std::string_view name) {
    const auto* value = fields.take (name);
    if (!value) {
        return std::nullopt;
    }
    const auto time =
    value->is_string () ? parseTime (value->get<std::string> ()) : std::nullopt;
    if (!time) {
        throw JetStreamError::invalidJson (
        "cannot parse the time in " + std::string (name));
    }
    return time;
}

} // namespace

int64_t JetStreamSettings::defaultMaxMemory () {
    return static_cast<int64_t> (sysconf (_SC_PHYS_PAGES)) *
    sysconf (_SC_PAGE_SIZE) / 4 * 3;
}

class JetStream::Impl {
    public:
    Impl (Accounts& accounts,
    const JetStreamSettings& settings,
    std::string serverName,
    std::span<const StorageThread> threads);
    ~Impl ();
    void stop ();

    private:
    class Thread;
    class Receiver;
    class Host;
    class Tenant;

    // One request to the API, on its way through the threads.
    struct Request {
        std::shared_ptr<Tenant> tenant;
        std::string subject;
        std::string reply;
        std::string headers;
        std::string body;
        std::string sender;
        // Of the response, without the common part.
        std::string type{};
        // What a response with an error has in addition.
        json emptyResponse = json::object ();
        // Leaves no trace when it works. Like in nats-server, that is only so
        // for reading messages.
        bool isQuiet{};
    };

    const JetStreamSettings _settings;
    const std::string _serverName;
    // Then it does not need any settings for streams.
    const bool _isOnlyAccount;
    // What the streams of the whole server use, and what is promised to them.
    struct Space {
        StorageUsage usage;
        int64_t reserved{};
    };
    Space _memory;
    Space _storage;
    std::filesystem::path _directory;
    // So that only one server uses the directory.
    std::optional<File> _lock;
    // For slow work with files.
    asio::thread_pool _background{ 1 };
    std::optional<asio::steady_timer> _syncTimer;
    // Come before the tenants, whose streams use them.
    std::vector<std::unique_ptr<Thread>> _threads;
    std::vector<std::shared_ptr<Tenant>> _tenants;
    size_t _nextThread{};

    // Creates, changes and deletes all streams. Requests about the content of a
    // stream come to its own thread, in line with its messages. Only when there
    // was no such stream yet, they come here.
    Thread& manager () {
        return *_threads.front ();
    }
    // `thread` is the current one.
    void handle (Thread& thread, Request request);
    void handleStream (Thread& thread, Request request, std::span<const std::string_view> tokens);
    void handleConsumer (Request request, std::span<const std::string_view> tokens);
    void checkCommon (const Request& request) const;

    // Answers with the result of work (), or with the JetStreamError it throws.
    template <typename Work>
    void respond (Thread& thread, Request& request, Work&& work);
    // The same on the thread of a stream: work (stream).
    template <typename Work>
    void withStream (Thread& thread, Request request, std::string_view name, Work work);
    void send (Thread& thread, const Request& request, json response, bool isError);

    json accountInfo (const Tenant& tenant) const;
    json createStream (const Request& request, std::string_view name);
    json updateStream (const Request& request, std::string_view name, json& event);
    json deleteStream (const Request& request, std::string_view name);
    json listStreams (const Request& request, bool onlyNames);
    void purge (Thread& thread, Request request, std::string_view name);
    void getMessage (Thread& thread, Request request, std::string_view name);
    void deleteMessage (Thread& thread, Request request, std::string_view name);
    void streamInfo (Thread& thread, Request request, std::string_view name);

    Space& spaceFor (const StreamConfig& config) {
        return config.storage == StreamConfig::Storage::File ? _storage : _memory;
    }
    void checkLimits (const Tenant& tenant,
    const StreamConfig& config,
    int64_t moreBytes,
    int64_t reservedByAccount);
    void openDirectory ();
    void loadStreams ();
    // Null when it does not work. Then the files stay as they are.
    std::unique_ptr<Stream> loadStream (Tenant& tenant, const std::filesystem::path& directory);
    // Throws JetStreamError.
    std::unique_ptr<Stream> makeStream (Tenant& tenant, const StreamConfig& config);
    std::shared_ptr<Host>
    addStream (Tenant& tenant, Thread& thread, std::unique_ptr<Stream> stream);
    Thread& nextThread () {
        return *_threads[_nextThread++ % _threads.size ()];
    }
    std::filesystem::path directoryOf (const Tenant& tenant) const;
    Stream::Files filesIn (const std::filesystem::path& directory);
    void deleteLater (const std::filesystem::path& directory);
    // Again and again.
    void waitForSync ();
    json makeStreamEvent (std::string_view stream, const char* action) const;
    void sendStreamEvent (Tenant& tenant, const json& event, const char* subject);
};

// Everything that gets messages from the shards.
class JetStream::Impl::Receiver : public MessageSink,
                                  public std::enable_shared_from_this<Receiver> {
    public:
    Receiver (Thread& thread, InternalQueue limits);

    // Never handles anything right away: the shard may be in the middle of
    // publishing.
    void queue (Buffer&& data) final;
    // Handles messages that follow each other in one buffer.
    virtual void process (std::string_view messages) = 0;

    Thread& thread;
    const std::shared_ptr<Output> output;
};

class JetStream::Impl::Thread : public Publisher {
    public:
    Thread (const StorageThread& thread, const std::string& serverName)
    : Publisher (thread.shard), context (thread.context), _serverName (serverName) {
    }

    Shard& shard () {
        return _shard;
    }

    void add (std::shared_ptr<Receiver> receiver, Buffer&& data) {
        if (_inbox.empty ()) {
            asio::post (context, [this] { processInbox (); });
        }
        _inbox.emplace_back (std::move (receiver), std::move (data));
    }

    void send (Account& account, std::string_view subject, std::string_view data, size_t headers = 0) {
        publish (routes (account),
        { subject, "", headers > 0 ? std::optional (headers) : std::nullopt, data }, nullptr);
    }
    // Instead of an answer, when there was no room for a message.
    void refuse (Account& account, std::string_view reply, json answer) {
        constexpr std::string_view STATUS =
        "NATS/1.0 429 Too Many Requests\r\n\r\n";
        answer["error"] = JetStreamError (429, 10167, "too many requests");
        send (account, reply, std::string (STATUS) + toText (answer), STATUS.size ());
    }
    bool isWanted (Account& account, std::string_view subject) {
        return hasReceivers (routes (account), subject);
    }
    void flush () {
        _shard.flush ();
    }

    asio::io_context& context;
    // No timers must start any more.
    bool stopping{};
    // Here, because a stream can outlive the context.
    std::unordered_map<const Receiver*, asio::steady_timer> timers;

    private:
    const std::string& _serverName;
    std::vector<std::pair<std::shared_ptr<Receiver>, Buffer>> _inbox;
    std::unordered_map<const Account*, std::shared_ptr<RouteCache>> _routes;

    RouteCache& routes (Account& account) {
        auto& cache = _routes[&account];
        if (!cache) {
            cache = _shard.routes (account);
        }
        return *cache;
    }

    // The confirmations for all of it go out together.
    void processInbox () {
        for (auto& [receiver, data] : std::exchange (_inbox, {})) {
            receiver->process (data.view ());
            receiver->output->pending -= data.size ();
        }
        flush ();
    }

    std::string describe (bool, bool, std::string_view) const override {
        return toText ({ { "server", _serverName } });
    }
};

JetStream::Impl::Receiver::Receiver (Thread& thread, InternalQueue limits)
: thread (thread),
  output (
  std::make_shared<Output> (thread.shard ().index (), thread.shard ().count (), this, limits)) {
}

void JetStream::Impl::Receiver::queue (Buffer&& data) {
    thread.add (shared_from_this (), std::move (data));
}

// A stream together with its place in the server.
class JetStream::Impl::Host : public Receiver {
    public:
    Host (Thread& thread, Tenant& tenant, Account& account, std::unique_ptr<Stream> stream, size_t maxQueued)
    : Receiver (thread, { maxQueued }), _tenant (tenant), _account (account),
      _stream (std::move (stream)),
      _answerStart ("{\"stream\":" + toText (_stream->config ().name) + ",\"seq\":") {
    }

    // Runs work (stream), or returns false when it was deleted.
    template <typename Work> bool use (Work&& work) {
        const std::lock_guard lock (_mutex);
        if (_stream) {
            work (*_stream);
        }
        return _stream != nullptr;
    }
    // Only for the manager, which is the only one to change it.
    const StreamConfig& config () const {
        return _stream->config ();
    }

    // Keeps this alive as long as anything can be on its way: requests need an
    // answer also when the stream is deleted meanwhile.
    std::shared_ptr<Output> target () {
        return { shared_from_this (), output.get () };
    }

    void subscribe (const std::vector<std::string>& subjects) {
        for (const auto& subject : subjects) {
            _account.subscribers ().subscribe (target (), { subject, "", subject });
        }
    }
    void unsubscribe (const std::string& subject) {
        _account.subscribers ().unsubscribe (*output, { subject });
    }

    void process (std::string_view messages) override {
        std::unique_lock lock (_mutex);
        const Timestamp now = currentTime ();
        if (_stream && _stream->needsFlush ()) {
            // Records in files are at most twice as large.
            _stream->prepare (2 * messages.size ());
        }
        while (!messages.empty ()) {
            const auto message = InternalMessage::read (messages);
            if (message.isRequest) {
                confirm ();
                lock.unlock ();
                handleRequest (message);
                lock.lock ();
            } else if (_stream) {
                store (message, now);
            }
        }
        confirm ();
        // Usually there is a timer already.
        if (_stream && _timerAt == INT64_MAX) {
            expire (now);
        }
    }

    // Removes old messages now, and again when it is time for the next ones.
    void startTimer () {
        const std::lock_guard lock (_mutex);
        if (_stream) {
            expire (currentTime ());
        }
    }

    // Deletes the stream. Its files end up in `trash`, and std::system_error is
    // thrown when that fails. The memory is given back on its own thread,
    // because that can take a while.
    void close (const std::filesystem::path& trash) {
        std::unique_ptr<Stream> stream;
        {
            const std::lock_guard lock (_mutex);
            if (_stream->needsFlush ()) {
                _stream->moveFiles (trash);
            }
            stream = std::move (_stream);
        }
        _account.subscribers ().removeClient (*output);
        stream->releaseUsage ();
        asio::post (thread.context,
        [self = shared_from_this (), this, stream = std::move (stream)] () mutable {
            thread.timers.erase (this);
            stream.reset ();
        });
    }
    // When no thread runs any more.
    void drop () {
        _stream.reset ();
    }

    private:
    Tenant& _tenant;
    Account& _account;
    // Held for a whole batch, so it costs little.
    std::mutex _mutex;
    std::unique_ptr<Stream> _stream;
    Timestamp _timerAt = INT64_MAX;
    const std::string _answerStart;
    // Those who wait until their message is in a file.
    struct Waiting {
        std::string_view reply;
        std::expected<PublishResult, JetStreamError> result;
    };
    std::vector<Waiting> _waiting;

    void handleRequest (const InternalMessage& message);

    void store (const InternalMessage& message, Timestamp now) {
        const bool wantsAnswer = !message.reply.empty () && !_stream->config ().noAck;
        if (message.isDropped) {
            if (wantsAnswer) {
                thread.refuse (_account, message.reply,
                { { "stream", _stream->config ().name }, { "seq", 0 } });
            }
            return;
        }
        auto result =
        _stream->publish (message.subject, message.headers, message.data, now);
        if (wantsAnswer && _stream->needsFlush ()) {
            _waiting.push_back ({ message.reply, std::move (result) });
        } else if (wantsAnswer) {
            answer (message.reply, result);
        }
    }

    // Writes all new messages, and only then tells their publishers.
    void confirm () {
        if (!_stream || !_stream->needsFlush ()) {
            return;
        }
        const auto failure = _stream->flush ();
        for (auto& [reply, result] : _waiting) {
            // Also duplicates of those that are lost.
            if (failure && result && result->sequence >= failure->sequence) {
                result = std::unexpected (failure->error);
            }
            answer (reply, result);
        }
        _waiting.clear ();
    }

    void answer (std::string_view reply,
    const std::expected<PublishResult, JetStreamError>& result) {
        thread.send (_account, reply,
        result ? fmt::format ("{}{}{}}}", _answerStart, result->sequence,
                 result->isDuplicate ? ",\"duplicate\": true" : "") :
                 toText ({ { "error", result.error () },
                 { "stream", _stream->config ().name }, { "seq", 0 } }));
    }

    void expire (Timestamp now) {
        const auto next = _stream->expire (now);
        _timerAt        = next && !thread.stopping ? *next : INT64_MAX;
        if (_timerAt == INT64_MAX) {
            thread.timers.erase (this);
            return;
        }
        // Not for every message on its own, and never too far in the future for
        // a timer.
        constexpr int64_t SHORTEST = 10'000'000, LONGEST = 3'600'000'000'000;
        auto& timer = thread.timers.try_emplace (this, thread.context).first->second;
        timer.expires_after (
        std::chrono::nanoseconds (std::clamp (_timerAt - now, SHORTEST, LONGEST)));
        timer.async_wait ([weak = weak_from_this (), this] (const asio::error_code& error) {
            const auto self = weak.lock ();
            if (self && !error) {
                startTimer ();
            }
        });
    }
};

// An account and its streams.
class JetStream::Impl::Tenant : public Receiver, public RequestRouter {
    public:
    Tenant (Impl& impl, Account& account)
    : Receiver (impl.manager (), { impl._settings.maxQueuedRequests, this }),
      account (account),
      isEnabled (account.jetStream () || impl._isOnlyAccount), _impl (impl) {
        if (account.jetStream ()) {
            limits = *account.jetStream ();
        }
        memory.max  = limits.maxMemory;
        storage.max = limits.maxStorage;
        account.subscribers ().subscribe (output, { std::string (API) + ">", "", "1" });
    }

    void process (std::string_view messages) override {
        while (!messages.empty ()) {
            handle (thread, InternalMessage::read (messages));
        }
    }
    // Runs on the current thread, which is the one of the stream or the manager.
    void handle (Thread& current, const InternalMessage& message) {
        // Somebody else may answer instead: an account can import the API of
        // another one.
        bool isImported = false;
        account.matchServices (message.subject,
        [&isImported] (const ServiceImport*) { isImported = true; });
        if (isImported) {
            return;
        }
        if (message.isDropped) {
            if (!message.reply.empty ()) {
                current.refuse (account, message.reply, json::object ());
            }
            return;
        }
        const auto passedOn = findHeader (message.headers, "Nats-Request-Info");
        _impl.handle (current,
        { std::static_pointer_cast<Tenant> (shared_from_this ()),
        std::string (message.subject), std::string (message.reply),
        std::string (message.headers), std::string (message.data),
        std::string (message.sender.empty () ? passedOn : message.sender) });
    }

    // Requests that have to stay in line with the messages of a stream.
    std::shared_ptr<Output> findTarget (std::string_view subject) const override {
        for (const std::string_view action : { "INFO.", "PURGE.", "MSG.GET.", "MSG.DELETE." }) {
            std::string_view rest = subject.substr (API.size ());
            if (rest.starts_with (STREAM_API) &&
            rest.substr (STREAM_API.size ()).starts_with (action)) {
                const auto host =
                find (rest.substr (STREAM_API.size () + action.size ()));
                return host ? host->target () : nullptr;
            }
        }
        return nullptr;
    }

    std::shared_ptr<Host> find (std::string_view name) const {
        const std::shared_lock lock (_mutex);
        const auto it = streams.find (name);
        return it == streams.end () ? nullptr : it->second;
    }
    void add (std::string_view name, std::shared_ptr<Host> host) {
        const std::lock_guard lock (_mutex);
        streams.emplace (name, std::move (host));
    }
    void remove (std::string_view name) {
        const std::lock_guard lock (_mutex);
        streams.erase (streams.find (name));
    }
    // Leaves out the stream with this name.
    int64_t reserved (StreamConfig::Storage storage, std::string_view without = {}) const {
        int64_t result = 0;
        for (const auto& [name, host] : streams) {
            const auto& config = host->config ();
            result += name == without || config.storage != storage ?
            0 :
            std::max<int64_t> (0, config.maxBytes);
        }
        return result;
    }
    StorageUsage& usageFor (const StreamConfig& config) {
        return config.storage == StreamConfig::Storage::File ? storage : memory;
    }
    bool overlaps (const StreamConfig& config) const {
        SubjectSet wanted;
        for (const auto& subject : config.subjects) {
            wanted.add (subject);
        }
        return std::ranges::any_of (streams, [&config, &wanted] (const auto& entry) {
            return entry.first != config.name &&
            std::ranges::any_of (
            entry.second->config ().subjects, [&wanted] (const auto& used) {
                return wanted.findOverlap (used).has_value ();
            });
        });
    }

    Account& account;
    const bool isEnabled;
    JetStreamLimits limits;
    StorageUsage memory;
    StorageUsage storage;
    std::atomic<uint64_t> requests{};
    std::atomic<uint64_t> errors{};
    // Only for the manager, others use find ().
    std::map<std::string, std::shared_ptr<Host>, std::less<>> streams;

    private:
    Impl& _impl;
    // For changes, and for reading on other threads.
    mutable std::shared_mutex _mutex;
};

void JetStream::Impl::Host::handleRequest (const InternalMessage& message) {
    _tenant.handle (thread, message);
}

JetStream::Impl::Impl (Accounts& accounts,
const JetStreamSettings& settings,
std::string serverName,
std::span<const StorageThread> threads)
: _settings (settings), _serverName (std::move (serverName)),
  _isOnlyAccount (accounts.count () == 1) {
    _memory.usage.max = settings.maxMemory;
    openDirectory ();
    for (const auto& thread : threads) {
        _threads.push_back (std::make_unique<Thread> (thread, _serverName));
    }
    accounts.visit ([this] (Account& account) {
        _tenants.push_back (std::make_shared<Tenant> (*this, account));
    });
    loadStreams ();
    _syncTimer.emplace (manager ().context);
    waitForSync ();
}

void JetStream::Impl::openDirectory () {
    _directory = _settings.directory;
    if (_directory.empty ()) {
        _directory = std::filesystem::temp_directory_path ();
        spdlog::warn (
        "Streams are in a temporary directory, and can get lost when this "
        "machine restarts. Set store_dir to change that");
    }
    // Next to files of nats-server, which look different.
    _directory /= "stanxx";
    std::filesystem::create_directories (_directory);
    const auto lock = _directory / "lock";
    if (!std::filesystem::exists (lock)) {
        replaceFile (lock, "");
    }
    _lock.emplace (lock, File::Mode::Write);
    if (!_lock->lock ()) {
        throw std::runtime_error (
        "another server uses the streams in " + _directory.string ());
    }
    spdlog::info ("Streams are in {}", _directory.string ());
}

std::filesystem::path JetStream::Impl::directoryOf (const Tenant& tenant) const {
    return _directory / toFileName (tenant.account.name ());
}

Stream::Files JetStream::Impl::filesIn (const std::filesystem::path& directory) {
    return { directory, _settings.syncAlways, [this] (std::function<void ()> work) {
                asio::post (_background, std::move (work));
            } };
}

void JetStream::Impl::deleteLater (const std::filesystem::path& directory) {
    asio::post (_background, [directory] {
        std::error_code error;
        std::filesystem::remove_all (directory, error);
        if (error) {
            spdlog::warn ("can not delete {}: {}", directory.string (), error.message ());
        }
    });
}

void JetStream::Impl::waitForSync () {
    _syncTimer->expires_after (_settings.syncInterval);
    _syncTimer->async_wait ([this] (const asio::error_code& error) {
        if (error || manager ().stopping) {
            return;
        }
        for (const auto& tenant : _tenants) {
            for (const auto& [name, host] : tenant->streams) {
                asio::post (host->thread.context, [host] {
                    host->use ([] (Stream& stream) { stream.startSync (); });
                });
            }
        }
        waitForSync ();
    });
}

std::unique_ptr<Stream> JetStream::Impl::loadStream (Tenant& tenant,
const std::filesystem::path& directory) {
    try {
        return Stream::load (
        tenant.storage, _storage.usage, filesIn (directory), currentTime ());
    } catch (const std::exception& error) {
        spdlog::error (
        "can not load the stream in {}: {}", directory.string (), error.what ());
        return nullptr;
    }
}

// All threads at the same time, because reading can take long.
void JetStream::Impl::loadStreams () {
    struct Found {
        Tenant* tenant;
        std::filesystem::path directory;
        std::unique_ptr<Stream> stream{};
    };
    std::vector<Found> found;
    std::unordered_set<std::string> known{ "lock" };
    for (const auto& tenant : _tenants) {
        const auto directory = directoryOf (*tenant);
        if (!tenant->isEnabled || !std::filesystem::exists (directory)) {
            continue;
        }
        known.insert (directory.filename ());
        for (const auto& entry : std::filesystem::directory_iterator (directory)) {
            if (!entry.is_directory ()) {
                spdlog::warn ("{} is not a stream", entry.path ().string ());
            } else if (Stream::isUnfinished (entry.path ())) {
                deleteLater (entry.path ());
            } else {
                found.push_back ({ tenant.get (), entry.path () });
            }
        }
    }
    for (const auto& entry : std::filesystem::directory_iterator (_directory)) {
        const std::string name = entry.path ().filename ();
        if (name.starts_with (DELETED)) {
            deleteLater (entry.path ());
        } else if (!known.contains (name)) {
            spdlog::warn ("no account uses the streams in {}", entry.path ().string ());
        }
    }
    // Always the same order, whatever the file system says.
    std::ranges::sort (found, {}, &Found::directory);
    {
        std::vector<std::jthread> threads;
        std::atomic<size_t> next{};
        for (size_t i = 0; i < std::min (_threads.size (), found.size ()); i++) {
            threads.emplace_back ([this, &found, &next] {
                for (size_t j = next++; j < found.size (); j = next++) {
                    found[j].stream = loadStream (*found[j].tenant, found[j].directory);
                }
            });
        }
    }
    for (auto& [tenant, directory, stream] : found) {
        if (stream && tenant->find (stream->config ().name)) {
            spdlog::error (
            "{} has the same stream as another directory", directory.string ());
        } else if (stream) {
            Thread& thread  = nextThread ();
            const auto host = addStream (*tenant, thread, std::move (stream));
            asio::post (thread.context, [host] { host->startTimer (); });
        }
    }
    if (_settings.maxStorage) {
        _storage.usage.max = _settings.maxStorage;
        return;
    }
    std::error_code error;
    const auto space = std::filesystem::space (_directory, error);
    // What is used already must still fit.
    _storage.usage.max = error ?
    INT64_MAX :
    static_cast<int64_t> (space.available / 4 * 3) + _storage.usage.used;
}

std::shared_ptr<JetStream::Impl::Host>
JetStream::Impl::addStream (Tenant& tenant, Thread& thread, std::unique_ptr<Stream> stream) {
    const StreamConfig config = stream->config ();
    spaceFor (config).reserved += std::max<int64_t> (0, config.maxBytes);
    const auto host = std::make_shared<Host> (
    thread, tenant, tenant.account, std::move (stream), _settings.maxQueued);
    tenant.add (config.name, host);
    // Whoever hears about the stream can use it, so this comes before.
    host->subscribe (config.subjects);
    return host;
}

JetStream::Impl::~Impl () {
    // What is left in the queues of the threads can keep them alive for longer.
    for (const auto& tenant : _tenants) {
        for (const auto& [name, host] : tenant->streams) {
            host->drop ();
        }
        tenant->streams.clear ();
    }
    // Everything must be safe on the disk before this ends.
    _background.join ();
}

void JetStream::Impl::stop () {
    for (auto& thread : _threads) {
        asio::post (thread->context, [&thread = *thread] {
            thread.stopping = true;
            thread.timers.clear ();
        });
    }
    asio::post (manager ().context, [this] { _syncTimer->cancel (); });
}

void JetStream::Impl::send (Thread& thread, const Request& request, json response, bool isError) {
    Tenant& tenant         = *request.tenant;
    response["type"]       = API_TYPE + request.type + "_response";
    const std::string text = toText (response);
    if (!request.reply.empty ()) {
        thread.send (tenant.account, request.reply, text);
    }
    if (request.isQuiet && !isError) {
        return;
    }
    tenant.requests++;
    tenant.errors += isError ? 1 : 0;
    if (thread.isWanted (tenant.account, API_ADVISORY)) {
        json event        = makeEvent ("api_audit");
        event["server"]   = _serverName;
        event["client"]   = json::parse (request.sender, nullptr, false);
        event["subject"]  = request.subject;
        event["response"] = text;
        if (event["client"].is_discarded ()) {
            event["client"] = nullptr;
        }
        if (!request.body.empty ()) {
            event["request"] = request.body;
        }
        thread.send (tenant.account, API_ADVISORY, toText (event));
    }
}

template <typename Work>
void JetStream::Impl::respond (Thread& thread, Request& request, Work&& work) {
    try {
        send (thread, request, work (), false);
    } catch (const JetStreamError& error) {
        json response     = std::move (request.emptyResponse);
        response["error"] = error;
        send (thread, request, std::move (response), error.isFailure);
    }
    thread.flush ();
}

template <typename Work>
void JetStream::Impl::withStream (Thread& thread, Request request, std::string_view name, Work work) {
    const auto host = request.tenant->find (name);
    if (!host) {
        respond (thread, request,
        [] () -> json { throw JetStreamError::streamNotFound (); });
        return;
    }
    asio::dispatch (host->thread.context,
    [this, host, request = std::move (request), work = std::move (work)] () mutable {
        respond (host->thread, request, [&host, &work] {
            json result;
            if (!host->use (
                [&result, &work] (Stream& stream) { result = work (stream); })) {
                throw JetStreamError::streamNotFound ();
            }
            return result;
        });
    });
}

// What every request needs.
void JetStream::Impl::checkCommon (const Request& request) const {
    if (const auto level = findHeader (request.headers, "Nats-Required-Api-Level");
        !level.empty ()) {
        int number{};
        const char* end          = level.data () + level.size ();
        const auto [stop, error] = std::from_chars (level.data (), end, number);
        if (error != std::errc () || stop != end || number > JETSTREAM_API_LEVEL) {
            throw JetStreamError (412, 10185, "JetStream minimum api level required");
        }
    }
    if (!request.tenant->isEnabled) {
        throw JetStreamError (503, 10039, "JetStream not enabled for account");
    }
}

// Like in nats-server, nobody answers requests that do not exist.
void JetStream::Impl::handle (Thread& thread, Request request) {
    const std::string subject = request.subject;
    const auto tokens         = splitSubject (subject);
    // After "$JS.API".
    const std::span<const std::string_view> rest = std::span (tokens).subspan (2);
    if (rest.size () == 1 && rest[0] == "INFO") {
        request.type = "account_info";
        respond (manager (), request, [this, &request] {
            checkCommon (request);
            return accountInfo (*request.tenant);
        });
    } else if (rest.size () > 1 && rest[0] == "STREAM") {
        handleStream (thread, std::move (request), rest.subspan (1));
    } else if (rest.size () > 1 && rest[0] == "CONSUMER") {
        handleConsumer (std::move (request), rest.subspan (1));
    }
}

void JetStream::Impl::handleStream (Thread& thread,
Request request,
std::span<const std::string_view> tokens) {
    const auto is = [&tokens] (std::initializer_list<std::string_view> words, size_t names) {
        return tokens.size () == words.size () + names &&
        std::ranges::equal (words, tokens.first (words.size ()));
    };
    const std::string_view name = tokens.back ();
    // Those for the manager.
    const auto answer = [this, &request] (const char* type, auto&& work) {
        request.type = type;
        respond (manager (), request, [this, &request, &work] () -> json {
            checkCommon (request);
            return work ();
        });
    };
    // Those for the thread of a stream.
    const auto passOn = [this, &thread, &request] (const char* type, json empty, auto&& work) {
        request.type          = type;
        request.emptyResponse = std::move (empty);
        try {
            checkCommon (request);
            work ();
        } catch (const JetStreamError& error) {
            respond (thread, request, [&error] () -> json { throw error; });
        }
    };

    if (is ({ "CREATE" }, 1)) {
        answer ("stream_create", [&] { return createStream (request, name); });
    } else if (is ({ "UPDATE" }, 1)) {
        json event;
        answer (
        "stream_update", [&] { return updateStream (request, name, event); });
        if (!event.is_null ()) {
            sendStreamEvent (*request.tenant, event, "UPDATED");
        }
    } else if (is ({ "DELETE" }, 1)) {
        answer ("stream_delete", [&] { return deleteStream (request, name); });
    } else if (is ({ "NAMES" }, 0)) {
        request.emptyResponse = { { "total", 0 }, { "offset", 0 },
            { "limit", 0 }, { "streams", nullptr } };
        answer ("stream_names", [&] { return listStreams (request, true); });
    } else if (is ({ "LIST" }, 0)) {
        request.emptyResponse = { { "total", 0 }, { "offset", 0 },
            { "limit", 0 }, { "streams", json::array () } };
        answer ("stream_list", [&] { return listStreams (request, false); });
    } else if (is ({ "INFO" }, 1)) {
        passOn ("stream_info", { { "total", 0 }, { "offset", 0 }, { "limit", 0 } },
        [&] { streamInfo (thread, request, name); });
    } else if (is ({ "PURGE" }, 1)) {
        passOn ("stream_purge", { { "purged", 0 } },
        [&] { purge (thread, request, name); });
    } else if (is ({ "MSG", "GET" }, 1)) {
        passOn ("stream_msg_get", json::object (),
        [&] { getMessage (thread, request, name); });
    } else if (is ({ "MSG", "DELETE" }, 1)) {
        passOn ("stream_msg_delete", json::object (),
        [&] { deleteMessage (thread, request, name); });
    } else if (is ({ "SNAPSHOT" }, 1)) {
        answer ("stream_snapshot", [] () -> json {
            throw JetStreamError (500, 10064, std::string ("snapshot failed: ") + NOT_YET);
        });
    } else if (is ({ "RESTORE" }, 1)) {
        answer ("stream_restore", [] () -> json {
            throw JetStreamError (500, 10062, std::string ("restore failed: ") + NOT_YET);
        });
    } else if (is ({ "LEADER", "STEPDOWN" }, 1) || is ({ "PEER", "REMOVE" }, 1)) {
        answer (tokens[0] == "PEER" ? "stream_remove_peer" : "stream_leader_stepdown",
        [] () -> json {
            throw JetStreamError (503, 10010, "JetStream clustering support required");
        });
    }
}

// There are none yet. Says so in a way that clients understand.
void JetStream::Impl::handleConsumer (Request request,
std::span<const std::string_view> tokens) {
    const auto action = tokens[0];
    const auto answer = [this, &request] (
                        const char* type, std::string_view stream, auto&& work) {
        request.type = type;
        respond (manager (), request, [this, &request, stream, &work] () -> json {
            checkCommon (request);
            if (!request.tenant->find (stream)) {
                throw JetStreamError::streamNotFound ();
            }
            return work ();
        });
    };
    if ((action == "CREATE" && tokens.size () >= 2) ||
    (action == "DURABLE" && tokens.size () == 4 && tokens[1] == "CREATE")) {
        answer ("consumer_create", tokens[action == "CREATE" ? 1 : 2], [] () -> json {
            throw JetStreamError (500, 10012, std::string ("consumers are ") + NOT_YET);
        });
    } else if ((action == "NAMES" || action == "LIST") && tokens.size () == 2) {
        request.emptyResponse = { { "total", 0 }, { "offset", 0 },
            { "limit", 0 }, { "consumers", json::array () } };
        const bool onlyNames  = action == "NAMES";
        answer (onlyNames ? "consumer_names" : "consumer_list", tokens[1], [&] () -> json {
            json result     = request.emptyResponse;
            result["limit"] = onlyNames ? NAMES_LIMIT : LIST_LIMIT;
            return result;
        });
    } else if ((action == "INFO" || action == "DELETE") && tokens.size () == 3) {
        answer (action == "INFO" ? "consumer_info" : "consumer_delete",
        tokens[1], [] () -> json {
            throw JetStreamError (404, 10014, "consumer not found");
        });
    }
}

json JetStream::Impl::accountInfo (const Tenant& tenant) const {
    const auto limit = [] (const std::optional<int64_t>& value) {
        return value.value_or (-1);
    };
    const auto& limits = tenant.limits;
    return {
        { "memory", std::max<int64_t> (0, tenant.memory.used) },
        { "storage", std::max<int64_t> (0, tenant.storage.used) },
        { "reserved_memory", tenant.reserved (StreamConfig::Storage::Memory) },
        { "reserved_storage", tenant.reserved (StreamConfig::Storage::File) },
        { "streams", tenant.streams.size () },
        { "consumers", 0 },
        { "limits",
        { { "max_memory", limit (limits.maxMemory) },
        { "max_storage", limit (limits.maxStorage) },
        { "max_streams", limit (limits.maxStreams) },
        { "max_consumers", limit (limits.maxConsumers) },
        { "max_ack_pending", limit (limits.maxAckPending) },
        { "memory_max_stream_bytes", limit (limits.maxMemoryStreamBytes) },
        { "storage_max_stream_bytes", limit (limits.maxStorageStreamBytes) },
        { "max_bytes_required", limits.maxBytesRequired } } },
        { "api",
        { { "level", JETSTREAM_API_LEVEL }, { "total", tenant.requests.load () },
        { "errors", tenant.errors.load () } } },
    };
}

// Whether there is room for `moreBytes` in addition to what is reserved.
void JetStream::Impl::checkLimits (const Tenant& tenant,
const StreamConfig& config,
int64_t moreBytes,
int64_t reservedByAccount) {
    const auto& limits = tenant.limits;
    if (limits.maxConsumers && config.maxConsumers > *limits.maxConsumers) {
        throw JetStreamError (400, 10026, "maximum consumers limit reached");
    }
    // Without a limit there must at least be some room.
    const int64_t bytes = moreBytes < 0 ? 1 : moreBytes;
    const auto fits     = [bytes] (int64_t max, int64_t reserved) {
        return reserved <= max && bytes <= max - reserved;
    };
    const bool isFile  = config.storage == StreamConfig::Storage::File;
    const auto& space  = spaceFor (config);
    const auto& forOne = isFile ? limits.maxStorage : limits.maxMemory;
    if (!fits (forOne.value_or (INT64_MAX), reservedByAccount) ||
    !fits (*space.usage.max, space.reserved)) {
        throw isFile ? JetStreamError::noStorage () : JetStreamError::noMemory ();
    }
}

json JetStream::Impl::makeStreamEvent (std::string_view stream, const char* action) const {
    json event      = makeEvent ("stream_action");
    event["stream"] = stream;
    event["action"] = action;
    return event;
}

void JetStream::Impl::sendStreamEvent (Tenant& tenant, const json& event, const char* subject) {
    const std::string full =
    STREAM_ADVISORY + (subject + ("." + event["stream"].get<std::string> ()));
    if (manager ().isWanted (tenant.account, full)) {
        manager ().send (tenant.account, full, toText (event));
        manager ().flush ();
    }
}

std::unique_ptr<Stream>
JetStream::Impl::makeStream (Tenant& tenant, const StreamConfig& config) {
    std::optional<Stream::Files> files;
    if (config.storage == StreamConfig::Storage::File) {
        files = filesIn (directoryOf (tenant) / toFileName (config.name));
    }
    try {
        return std::make_unique<Stream> (
        config, tenant.usageFor (config), spaceFor (config).usage, files);
    } catch (const std::system_error& error) {
        spdlog::error ("can not create a stream: {}", error.what ());
        if (files && error.code () != std::errc::file_exists) {
            deleteLater (files->directory);
        }
        throw JetStreamError (500, 10049, errorText (error.code ()));
    }
}

json JetStream::Impl::createStream (const Request& request, std::string_view name) {
    Tenant& tenant      = *request.tenant;
    StreamConfig config = readStreamConfig (request.body, _settings.strict);
    if (config.name != name) {
        throw JetStreamError (400, 10056, "stream name in subject does not match request");
    }
    if (name.find_first_of ("\\/") != std::string_view::npos) {
        throw JetStreamError (400, 10128, "Stream name can not contain path separators");
    }
    if (config.sealed) {
        throw JetStreamError::invalidConfig (
        "stream configuration for create can not be sealed");
    }
    requireNoMirrorDirect (config);
    const auto existing    = tenant.find (name);
    const size_t others    = tenant.streams.size () - (existing ? 1 : 0);
    const auto& maxStreams = tenant.limits.maxStreams;
    if (maxStreams && others >= static_cast<size_t> (*maxStreams)) {
        throw JetStreamError (400, 10027, "maximum number of streams reached");
    }
    // Clients see the errors in this order. In nats-server, a stream that is
    // there already also needs this room, although nothing more is reserved.
    checkLimits (tenant, config, config.maxBytes, tenant.reserved (config.storage, name));
    validate (config, tenant.limits, _settings.maxDuplicateWindow);
    requireNoReplicas (config);
    setMetadata (config);
    if (existing) {
        if (existing->config () != config) {
            throw JetStreamError (400, 10058,
            "stream name already in use with a different configuration");
        }
        json result;
        existing->use ([&result] (Stream& stream) {
            result = stream.info (true, currentTime ());
        });
        result["did_create"] = true;
        return result;
    }
    checkLimits (tenant, config, config.maxBytes, tenant.reserved (config.storage));
    if (tenant.overlaps (config)) {
        throw JetStreamError (400, 10065, "subjects overlap with an existing stream");
    }

    auto stream = makeStream (tenant, config);
    json result = stream->info (true, currentTime ());
    // Did not exist before, like for nats-server also for the same settings.
    result["did_create"] = true;
    addStream (tenant, nextThread (), std::move (stream));
    sendStreamEvent (tenant, makeStreamEvent (name, "create"), "CREATED");
    return result;
}

json JetStream::Impl::updateStream (const Request& request, std::string_view name, json& event) {
    Tenant& tenant      = *request.tenant;
    StreamConfig config = readStreamConfig (request.body, _settings.strict);
    validate (config, tenant.limits, _settings.maxDuplicateWindow);
    if (config.name != name) {
        throw JetStreamError (400, 10056, "stream name in subject does not match request");
    }
    const auto host = tenant.find (name);
    if (!host) {
        throw JetStreamError::streamNotFound ();
    }
    // nats-server only checks it when creating a stream.
    requireNoMirrorDirect (config);
    const StreamConfig old = host->config ();
    validateUpdate (old, config);
    setMetadata (config);

    // Only what is new needs more room.
    const int64_t before = std::max<int64_t> (0, old.maxBytes);
    const int64_t after  = std::max<int64_t> (0, config.maxBytes);
    checkLimits (tenant, config, std::max<int64_t> (0, after - before),
    tenant.reserved (config.storage, name) + std::min (before, after));
    if (tenant.overlaps (config)) {
        throw JetStreamError (400, 10065, "subjects overlap with an existing stream");
    }

    json result;
    host->use ([&result, &config] (Stream& stream) {
        const Timestamp now = currentTime ();
        stream.configure (config, now);
        result = stream.info (true, now);
    });
    spaceFor (config).reserved += after - before;
    const std::unordered_set<std::string_view> kept (
    config.subjects.begin (), config.subjects.end ());
    for (const auto& subject : old.subjects) {
        if (!kept.contains (subject)) {
            host->unsubscribe (subject);
        }
    }
    // Leaves those alone that are there already.
    host->subscribe (config.subjects);
    asio::post (host->thread.context, [host] { host->startTimer (); });
    event = makeStreamEvent (name, "modify");
    return result;
}

json JetStream::Impl::deleteStream (const Request& request, std::string_view name) {
    if (!isEmptyRequest (request.body)) {
        throw JetStreamError (400, 10038, "expected an empty request payload");
    }
    Tenant& tenant  = *request.tenant;
    const auto host = tenant.find (name);
    if (!host) {
        throw JetStreamError::streamNotFound ();
    }
    const StreamConfig config = host->config ();
    // At once, so that there can be a new one with the same name.
    const auto trash =
    _directory / fmt::format ("{}{}-{}", DELETED, currentTime (), randomId ());
    try {
        host->close (trash);
    } catch (const std::system_error& error) {
        spdlog::error ("can not delete a stream: {}", error.what ());
        throw JetStreamError (500, 10067, errorText (error.code ()));
    }
    tenant.remove (name);
    if (config.storage == StreamConfig::Storage::File) {
        deleteLater (trash);
    }
    spaceFor (config).reserved -= std::max<int64_t> (0, config.maxBytes);
    sendStreamEvent (tenant, makeStreamEvent (name, "delete"), "DELETED");
    return { { "success", true } };
}

json JetStream::Impl::listStreams (const Request& request, bool onlyNames) {
    const json body = parseRequest (onlyJson (request.body));
    JsonObject fields (body, onlyNames ? "JSApiStreamNamesRequest" : "JSApiStreamListRequest");
    int64_t offset = 0;
    std::string filter;
    fields.read ("offset", offset);
    fields.read ("subject", filter);
    fields.finish (_settings.strict);

    std::vector<std::shared_ptr<Host>> found;
    for (const auto& [name, host] : request.tenant->streams) {
        if (filter.empty () ||
        (isSubscriptionSubject (filter) &&
        std::ranges::any_of (host->config ().subjects, [&filter] (const auto& subject) {
            return intersect (subject, filter).has_value ();
        }))) {
            found.push_back (host);
        }
    }
    const int64_t limit = onlyNames ? NAMES_LIMIT : LIST_LIMIT;
    const auto total    = static_cast<int64_t> (found.size ());
    offset              = std::clamp<int64_t> (offset, 0, total);
    json streams        = json::array ();
    const Timestamp now = currentTime ();
    for (int64_t i = offset; i < total && i < offset + limit; i++) {
        if (onlyNames) {
            streams.push_back (found[i]->config ().name);
        } else {
            found[i]->use ([&streams, now] (Stream& stream) {
                streams.push_back (stream.info (false, now));
            });
        }
    }
    if (onlyNames && streams.empty ()) {
        streams = nullptr;
    }
    return { { "total", total }, { "offset", offset }, { "limit", limit },
        { "streams", std::move (streams) } };
}

void JetStream::Impl::streamInfo (Thread& thread, Request request, std::string_view name) {
    const json body = parseRequest (onlyJson (request.body));
    JsonObject fields (body, "JSApiStreamInfoRequest");
    Stream::InfoRequest wanted;
    int64_t offset = 0;
    fields.read ("offset", offset);
    fields.read ("deleted_details", wanted.deletedDetails);
    fields.read ("subjects_filter", wanted.subjectsFilter);
    fields.finish (_settings.strict);
    wanted.offset = static_cast<uint64_t> (std::max<int64_t> (0, offset));
    withStream (thread, std::move (request), name,
    [this, wanted = std::move (wanted)] (Stream& stream) {
        json result       = stream.info (wanted, currentTime ());
        result["cluster"] = { { "leader", _serverName } };
        return result;
    });
}

void JetStream::Impl::purge (Thread& thread, Request request, std::string_view name) {
    const json body = parseRequest (onlyJson (request.body));
    JsonObject fields (body, "JSApiStreamPurgeRequest");
    PurgeRequest wanted;
    fields.read ("filter", wanted.filter);
    fields.read ("seq", wanted.sequence);
    fields.read ("keep", wanted.keep);
    fields.finish (_settings.strict);
    if ((wanted.sequence > 0 && wanted.keep > 0) || wanted.sequence > MAX_SEQUENCE) {
        throw JetStreamError::badRequest ();
    }
    withStream (thread, std::move (request), name,
    [wanted = std::move (wanted)] (Stream& stream) -> json {
        return { { "success", true }, { "purged", stream.purge (wanted) } };
    });
}

void JetStream::Impl::deleteMessage (Thread& thread, Request request, std::string_view name) {
    if (isEmptyRequest (request.body)) {
        throw JetStreamError::badRequest ();
    }
    const json body = parseRequest (request.body);
    JsonObject fields (body, "JSApiMsgDeleteRequest");
    uint64_t sequence = 0;
    bool noErase      = false;
    fields.read ("seq", sequence);
    fields.read ("no_erase", noErase);
    fields.finish (_settings.strict);
    withStream (thread, std::move (request), name, [sequence, noErase] (Stream& stream) -> json {
        stream.remove (sequence, !noErase);
        return { { "success", true } };
    });
}

void JetStream::Impl::getMessage (Thread& thread, Request request, std::string_view name) {
    if (isEmptyRequest (request.body)) {
        throw JetStreamError::badRequest ();
    }
    const json body = parseRequest (request.body);
    JsonObject fields (body, "JSApiMsgGetRequest");
    GetRequest wanted;
    int64_t batch = 0, maxBytes = 0;
    uint64_t upToSequence = 0;
    bool noHeaders        = false;
    std::vector<std::string> multiple;
    fields.read ("seq", wanted.sequence);
    fields.read ("last_by_subj", wanted.lastFor);
    fields.read ("next_by_subj", wanted.nextFor);
    wanted.since = readTime (fields, "start_time");
    fields.read ("no_hdr", noHeaders);
    fields.read ("batch", batch);
    fields.read ("max_bytes", maxBytes);
    // Only for direct requests. Not used here, like in nats-server.
    fields.read ("multi_last", multiple);
    fields.read ("up_to_seq", upToSequence);
    readTime (fields, "up_to_time");
    fields.finish (_settings.strict);
    const bool hasSequence = wanted.sequence > 0, hasLast = !wanted.lastFor.empty (),
               hasNext = !wanted.nextFor.empty (), hasTime = wanted.since.has_value ();
    if (batch > 0 || maxBytes > 0 || (!hasSequence && !hasLast && !hasNext && !hasTime) ||
    (hasSequence && (hasLast || hasTime)) || (hasLast && (hasTime || hasNext))) {
        throw JetStreamError::badRequest ();
    }
    request.isQuiet = true;
    withStream (thread, std::move (request), name,
    [wanted = std::move (wanted), noHeaders] (Stream& stream) -> json {
        const auto message = stream.get (wanted);
        json result{ { "subject", message.subject },
            { "seq", message.sequence }, { "time", formatTime (message.time) } };
        if (!message.data.empty ()) {
            result["data"] = toBase64 (message.data);
        }
        if (!message.headers.empty () && !noHeaders) {
            result["hdrs"] = toBase64 (message.headers);
        }
        return { { "message", std::move (result) } };
    });
}

JetStream::JetStream (Accounts& accounts,
const JetStreamSettings& settings,
std::string serverName,
std::span<const StorageThread> threads)
: _impl (std::make_unique<Impl> (accounts, settings, std::move (serverName), threads)) {
}

JetStream::~JetStream () = default;

void JetStream::stop () {
    _impl->stop ();
}

} // namespace stanxx
