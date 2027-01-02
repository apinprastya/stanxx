#include "jetstream.h"
#include "checksum.h"
#include "consumer_api.h"
#include "consumers.h"
#include "direct_get.h"
#include "file.h"
#include "internal_message.h"
#include "json_object.h"
#include "message_headers.h"
#include "publisher.h"
#include "random_text.h"
#include "stream_backup.h"
#include "stream_source.h"
#include "subject_set.h"
#include <algorithm>
#include <charconv>
#include <deque>
#include <fmt/format.h>
#include <map>
#include <mutex>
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
constexpr std::string_view PULL       = "$JS.API.CONSUMER.MSG.NEXT.";
constexpr std::string_view RESET      = "$JS.API.CONSUMER.RESET.";
constexpr std::string_view ACK        = "$JS.ACK.";
constexpr std::string_view FLOW       = "$JS.FC.";
constexpr const char* API_TYPE        = "io.nats.jetstream.api.v1.";
constexpr const char* STREAM_ADVISORY = "$JS.EVENT.ADVISORY.STREAM.";
constexpr const char* API_ADVISORY    = "$JS.EVENT.ADVISORY.API";
constexpr int64_t NAMES_LIMIT         = 1024;
constexpr int64_t LIST_LIMIT          = 256;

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
    return randomText (22);
}

json makeEvent (const std::string& type) {
    return { { "type", "io.nats.jetstream." + type }, { "id", randomId () },
        { "timestamp", formatTime (currentTime ()) } };
}

std::string makeIdentity (std::string_view identity) {
    return fmt::format ("NATS/1.0\r\n{}: {}\r\n\r\n", IDENTITY, identity);
}

void requireLevel (std::string_view headers) {
    if (!supportsRequiredLevel (headers)) {
        throw JetStreamError (412, 10185, "JetStream minimum api level required");
    }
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

// The other way round. Long names stay cut off.
std::string fromFileName (std::string_view name) {
    std::string result;
    for (size_t i = 0; i < name.size (); i++) {
        unsigned value = 0;
        if (name[i] == '%' && i + 2 < name.size () &&
        std::from_chars (&name[i + 1], &name[i + 1] + 2, value, 16).ec == std::errc ()) {
            result += static_cast<char> (value);
            i += 2;
        } else {
            result += name[i];
        }
    }
    return result;
}

// Directories with this in front are no longer needed.
constexpr std::string_view DELETED = "~deleted-";

void requireNoMirrorDirect (const StreamConfig& config) {
    if (config.mirrorDirect && !config.mirror) {
        throw JetStreamError::invalidConfig (
        "stream has no mirror but does have mirror direct");
    }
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
    void describe (Query query, std::function<void (json)> done);
    void findProblems (HealthQuery query, std::function<void (std::vector<Problem>)> done);

    private:
    class Thread;
    class Receiver;
    class Host;
    class Link;
    class Tenant;
    class Backup;
    class Restore;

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
        // For a response without an error. Set by the work itself.
        std::shared_ptr<std::string> responseHeaders{};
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
    const std::shared_ptr<SharedBatches> _batches = std::make_shared<SharedBatches> ();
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
    // Those that may still run. Only for the manager.
    std::vector<std::weak_ptr<Restore>> _restores;
    // The accounts and names of streams that are in files, but can not be used.
    // Does not change after the start.
    std::vector<std::pair<std::string, std::string>> _broken;

    // Creates, changes and deletes all streams. Requests about the content of a
    // stream come to its own thread, in line with its messages. Only when there
    // was no such stream yet, they come here.
    Thread& manager () {
        return *_threads.front ();
    }
    // `thread` is the current one.
    void handle (Thread& thread, Request request);
    void handleStream (Thread& thread, Request request, std::span<const std::string_view> tokens);
    void handleConsumer (Thread& thread, Request request, std::span<const std::string_view> tokens);
    void checkCommon (const Request& request) const;

    // Answers with the result of work (), or with the JetStreamError it throws.
    template <typename Work>
    void respond (Thread& thread, Request& request, Work&& work);
    // The same on the thread of a stream: work (stream), work (consumers,
    // stream) or work (consumers, stream, host).
    template <typename Work>
    void withStream (Thread& thread, Request request, std::string_view name, Work work);
    void send (Thread& thread, const Request& request, json response, bool isError);
    static json parseSender (const Request& request) {
        json result = json::parse (request.sender, nullptr, false);
        return result.is_discarded () ? json (nullptr) : result;
    }

    json accountInfo (const Tenant& tenant) const;
    void fillIn (json& target,
    const Query* query,
    Consumers& consumers,
    Stream& stream,
    uint64_t& messages,
    uint64_t& bytes) const;
    json createStream (const Request& request, std::string_view name);
    json updateStream (const Request& request, std::string_view name, json& event);
    json deleteStream (const Request& request, std::string_view name);
    json listStreams (const Request& request, bool onlyNames);
    void purge (Thread& thread, Request request, std::string_view name);
    void getMessage (Thread& thread, Request request, std::string_view name);
    void deleteMessage (Thread& thread, Request request, std::string_view name);
    void streamInfo (Thread& thread, Request request, std::string_view name);
    void startBackup (Thread& thread, Request request, std::string_view name);
    // Returns the response. It starts to listen right away.
    json startRestore (const Request& request, std::string_view name);
    // On the manager, when all of the stream is there. Takes it, or throws
    // JetStreamError.
    json finishRestore (Tenant& tenant, Thread& thread, std::unique_ptr<Stream>& stream);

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
    std::unique_ptr<Stream> makeStream (Tenant& tenant,
    const StreamConfig& config,
    const std::filesystem::path& directory);
    std::filesystem::path directoryFor (const Tenant& tenant, const StreamConfig& config) const {
        return directoryOf (tenant) / toFileName (config.name);
    }
    // For something that must be gone after the next start.
    std::filesystem::path temporaryDirectory () const {
        return _directory / fmt::format ("{}{}-{}", DELETED, currentTime (), randomId ());
    }
    void checkMaxStreams (const Tenant& tenant, size_t others) const;
    std::shared_ptr<Host>
    addStream (Tenant& tenant, Thread& thread, std::unique_ptr<Stream> stream);
    Thread& nextThread () {
        return *_threads[_nextThread++ % _threads.size ()];
    }
    std::filesystem::path directoryOf (const Tenant& tenant) const;
    Stream::Files filesIn (const std::filesystem::path& directory);
    // Only for one with a name that nobody uses again.
    void deleteLater (const std::filesystem::path& directory);
    // Again and again.
    void waitForSync ();
    json makeStreamEvent (std::string_view stream, const char* action) const;
    // `thread` is the current one.
    static void
    sendStreamEvent (Thread& thread, Tenant& tenant, const json& event, const char* subject);
    void sendStreamEvent (Tenant& tenant, const json& event, const char* subject) {
        sendStreamEvent (manager (), tenant, event, subject);
    }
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

    void send (Account& account,
    std::string_view subject,
    std::string_view data,
    size_t headers         = 0,
    std::string_view reply = "") {
        publish (routes (account),
        { subject, reply, headers > 0 ? std::optional (headers) : std::nullopt, data },
        nullptr);
    }
    void publishRequest (Account& account,
    std::string_view subject,
    std::string_view reply,
    std::string_view data) {
        publish (routes (account), { subject, reply, std::nullopt, data }, nullptr);
    }
    // Instead of an answer, when there was no room for a message.
    void refuse (Account& account, std::string_view reply, json answer) {
        constexpr std::string_view STATUS =
        "NATS/1.0 429 Too Many Requests\r\n\r\n";
        answer["error"] = JetStreamError (429, 10167, "too many requests");
        send (account, reply, std::string (STATUS) + toText (answer), STATUS.size ());
    }
    // Shows another subject to the receivers. Returns whether there were any.
    bool deliver (Account& account,
    std::string_view subject,
    std::string_view shown,
    std::string_view reply,
    std::string_view data,
    size_t headers) {
        return publish (routes (account),
        { subject, reply, headers > 0 ? std::optional (headers) : std::nullopt,
        data, false, shown },
        nullptr);
    }
    ConsumerOutput::Reader findReader (Account& account, std::string_view subject) {
        using enum ConsumerOutput::Reader;
        auto& cache        = routes (account);
        const auto& routes = cache.route (subject);
        // It is not known who is behind these.
        if (routes.services ||
        (canBeReserved (subject) && account.replies ().owns (subject))) {
            return Ready;
        }
        auto result      = None;
        const auto check = [this, &result] (const Route& route) {
            const Output& output = *route.subscriber->output;
            if (!output.closed && result != Ready) {
                result = _shard.isCongested (output) ? Slow : Ready;
            }
        };
        std::ranges::for_each (routes.subscribers, check);
        for (const auto& group : routes.queueGroups) {
            std::ranges::for_each (group, check);
        }
        return result;
    }
    bool isWanted (Account& account, std::string_view subject) {
        return hasReceivers (routes (account), subject);
    }
    // Instead of an answer, when there is nobody any more.
    void sendNoResponders (Account& account, const InternalMessage& request) {
        const std::string status =
        fmt::format ("NATS/1.0 503\r\nNats-Subject: {}\r\n\r\n", request.subject);
        send (account, request.reply, status, status.size ());
    }
    void flush () {
        _shard.flush ();
    }

    asio::io_context& context;
    // No timers must start any more.
    bool stopping{};
    // Here, because a stream can outlive the context.
    std::unordered_map<const void*, asio::steady_timer> timers;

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

// Gets what one StreamSource listens to, until that starts again: everything
// that is still on its way then ends here.
class JetStream::Impl::Link : public Receiver {
    public:
    Link (std::shared_ptr<Host> host, StreamSource* source, size_t maxQueued);
    void process (std::string_view messages) override;

    private:
    const std::weak_ptr<Host> _host;
    StreamSource* const _source;
};

// A stream together with its place in the server.
class JetStream::Impl::Host : public Receiver, private ConsumerOutput {
    public:
    Host (Thread& thread,
    Tenant& tenant,
    Account& account,
    std::unique_ptr<Stream> stream,
    std::shared_ptr<SharedBatches> batches,
    const JetStreamSettings& settings)
    : Receiver (thread, { settings.maxQueued }),
      allowsDirect (stream->config ().allowDirect), _tenant (tenant),
      _account (account), _maxAnswer (static_cast<int64_t> (settings.maxAnswer)),
      _maxPayload (account.limits ().maxPayload.value_or (settings.maxPayload)),
      _stream (std::move (stream)), _consumers (std::make_unique<Consumers> (*_stream,
                                    static_cast<ConsumerOutput&> (*this),
                                    currentTime ())),
      _answerStart ("{\"stream\":" + toText (_stream->config ().name) + ",\"seq\":"),
      _maxQueued (settings.maxQueued) {
        updateNames ();
        _stream->setBatches (std::move (batches), settings.maxPayload);
        _stream->sourceStatus = [this] (const SourceConfig& config) {
            const auto it = std::ranges::find_if (_sources, [&config] (const auto& source) {
                return source->state.config () == config;
            });
            return it == _sources.end () ? SourceStatus{} :
                                           (*it)->state.status (currentTime ());
        };
    }
    // Lets consumers send messages without being asked. Before that, clients
    // must be able to use the stream, because they answer at once.
    void start () {
        const std::lock_guard lock (_mutex);
        _isStarted = true;
        // None of them can be a direct one.
        for (const auto& name : _consumers->names ()) {
            listen (name, _consumers->find (name)->config ());
        }
    }

    // Whether clients can use a DirectGet. For all threads.
    std::atomic<bool> allowsDirect;
    // The same with the name of the stream that this is a mirror of.
    std::atomic<bool> isDirectMirror{};

    // Runs work (stream), or returns false when it was deleted.
    template <typename Work> bool use (Work&& work) {
        const std::lock_guard lock (_mutex);
        if (_stream) {
            work (*_stream);
        }
        return _stream != nullptr;
    }
    // The same with work (consumers, stream).
    template <typename Work> bool useConsumers (Work&& work) {
        const std::lock_guard lock (_mutex);
        if (_stream) {
            work (*_consumers, *_stream);
            updateNames ();
        }
        return _stream != nullptr;
    }
    // Lets the consumers go on after changes. Only on the thread of the stream.
    void startServing () {
        const std::lock_guard lock (_mutex);
        serve ();
        thread.flush ();
    }
    // Starts and stops reading from others, as the settings say. Only on the
    // thread of the stream.
    void startSources () {
        const std::lock_guard lock (_mutex);
        if (_stream) {
            updateSources ();
            wakeSources ();
            thread.flush ();
        }
    }
    // What has come for one of them.
    void receive (const Link& link, StreamSource* source, std::string_view messages) {
        const std::lock_guard lock (_mutex);
        const auto it = std::ranges::find_if (_sources,
        [&link] (const auto& entry) { return entry->link.get () == &link; });
        if (!_stream || it == _sources.end ()) {
            return;
        }
        if (_stream->needsFlush ()) {
            // Headers are added to each.
            _stream->prepare (4 * messages.size ());
        }
        const Timestamp now = currentTime ();
        // The link can be replaced meanwhile.
        while (!messages.empty () && (*it)->link.get () == &link) {
            const auto message = InternalMessage::read (messages);
            source->receive ({ message.subject, message.reply, message.headers,
                             message.data, message.isDropped },
            now);
        }
        source->flushed (confirm (), now);
        afterStoring (now);
        wakeSources ();
    }

    // For all threads.
    size_t consumerCount () const {
        const std::shared_lock lock (_namesMutex);
        return _names.size ();
    }
    // What clients can send to a consumer. Pull is also for a reset.
    enum class Kind { Pull, Ack, FlowControl };
    bool accepts (std::string_view name, Kind kind) const {
        const std::shared_lock lock (_namesMutex);
        const auto it = _names.find (name);
        return it != _names.end () &&
        (kind == Kind::Pull || (kind == Kind::Ack ? it->second.acks : it->second.flowControl));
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
            if (message.isRequest &&
            (message.subject.starts_with (ACK) || message.subject.starts_with (PULL) ||
            message.subject.starts_with (FLOW))) {
                // Reads nothing from the stream yet, so nothing must be flushed.
                handleClient (message, now);
            } else if (message.isRequest && message.subject.starts_with (RESET)) {
                // What was confirmed before must not come back.
                confirm ();
                settle (now);
                handleClient (message, now);
            } else if (message.isRequest && message.subject.starts_with (DIRECT_GET)) {
                confirm ();
                settle (now);
                answerDirect (message);
            } else if (message.isRequest) {
                confirm ();
                settle (now);
                lock.unlock ();
                handleRequest (message);
                lock.lock ();
            } else if (_stream && !message.isDropped &&
            _stream->needsFlush () && _stream->endsBatch (message.headers)) {
                // All or nothing, so it must not be in one write with others.
                confirm ();
                store (message, now);
                confirm ();
                _stream->prepare (2 * messages.size ());
            } else if (_stream) {
                store (message, now);
            }
        }
        confirm ();
        afterStoring (now);
    }

    // Removes old messages now, and again when it is time for the next ones.
    void startTimer () {
        const std::lock_guard lock (_mutex);
        if (_stream) {
            expire (currentTime ());
            serve ();
            thread.flush ();
        }
    }

    // Deletes the stream. Its files end up in `trash`, and std::system_error is
    // thrown when that fails. The memory is given back on its own thread,
    // because that can take a while.
    void close (const std::filesystem::path& trash) {
        // The second one uses the first one, so it has to end before.
        std::pair<std::unique_ptr<Stream>, std::unique_ptr<Consumers>> old;
        {
            const std::lock_guard lock (_mutex);
            if (_stream->needsFlush ()) {
                _stream->moveFiles (trash);
            }
            _listeners.clear ();
            old            = { std::move (_stream), std::move (_consumers) };
            isDirectMirror = false;
        }
        {
            const std::lock_guard lock (_namesMutex);
            _names.clear ();
        }
        _account.subscribers ().removeClient (*output);
        old.first->releaseUsage ();
        asio::post (thread.context,
        [self = shared_from_this (), this, old = std::move (old)] () mutable {
            thread.timers.erase (this);
            thread.timers.erase (&_serveAt);
            thread.timers.erase (&_sources);
            for (const auto& source : std::exchange (_sources, {})) {
                source->state.stop (true);
            }
            old.second->removeAll ();
            thread.flush ();
            old.second.reset ();
            old.first.reset ();
        });
    }
    // When no thread runs any more.
    void drop () {
        _listeners.clear ();
        _sources.clear ();
        _consumers.reset ();
        _stream.reset ();
    }

    private:
    Tenant& _tenant;
    Account& _account;
    const int64_t _maxAnswer;
    const size_t _maxPayload;
    // Held for a whole batch, so it costs little.
    std::mutex _mutex;
    std::unique_ptr<Stream> _stream;
    // Only for the thread of the stream. There as long as the stream is.
    std::unique_ptr<Consumers> _consumers;
    // Those in _consumers, and what they wait for.
    struct Accepted {
        bool acks;
        bool flowControl;
    };
    std::map<std::string, Accepted, std::less<>> _names;
    // For those that send to a subject, to hear who comes and goes there.
    struct Listener {
        std::string subject;
        std::string group;
        std::shared_ptr<void> watch;
    };
    std::unordered_map<std::string, Listener> _listeners;
    bool _isStarted{};
    mutable std::shared_mutex _namesMutex;
    Timestamp _timerAt = INT64_MAX;
    // When the timer for the consumers ends.
    Timestamp _serveAt = INT64_MAX;
    // serve () will be called again.
    bool _isServing{};
    const std::string _answerStart;
    // Those who wait until their message is in a file.
    struct Waiting {
        std::string_view reply;
        std::expected<PublishResult, JetStreamError> result;
    };
    std::vector<Waiting> _waiting;
    // Kept, so that not every answer needs new memory.
    std::string _content;

    // One other stream that this one reads from.
    struct Source : SourceOutput {
        Source (Host& host, const SourceConfig& config)
        : host (host),
          state (*host._stream, host._account.name (), config, *this, currentTime ()) {
        }
        ~Source () override {
            Source::disconnect ();
        }

        void listen (const std::string& subject) override {
            if (!link) {
                link = std::make_shared<Link> (
                std::static_pointer_cast<Host> (host.shared_from_this ()),
                &state, host._maxQueued);
            }
            host._account.subscribers ().subscribe (
            { link, link->output.get () }, { subject, "", subject });
        }
        void disconnect () override {
            if (link) {
                host._account.subscribers ().removeClient (*link->output);
                link.reset ();
            }
        }
        void send (const std::string& subject,
        std::string_view headers,
        std::string_view data,
        const std::string& reply) override {
            host.thread.send (host._account, subject,
            std::string (headers) += data, headers.size (), reply);
        }
        void stored (PublishResult result) override {
            if (!result.republication) {
                return;
            }
            if (host._stream->needsFlush ()) {
                host._waiting.push_back ({ "", std::move (result) });
            } else {
                host.answer ("", std::move (result));
            }
        }

        Host& host;
        std::shared_ptr<Link> link;
        StreamSource state;
    };
    const size_t _maxQueued;
    std::vector<std::unique_ptr<Source>> _sources;
    // When their timer ends.
    Timestamp _sourcesAt = INT64_MAX;

    void updateSources () {
        const auto& config = _stream->config ();
        std::vector<const SourceConfig*> wanted;
        if (config.mirror) {
            wanted.push_back (&*config.mirror);
        }
        for (const auto& source : config.sources) {
            wanted.push_back (&source);
        }
        const std::string& account = _account.name ();
        std::unordered_set<std::string> names;
        for (const auto* source : wanted) {
            names.insert (StreamSource::consumerName (config, account, *source));
        }
        std::erase_if (_sources, [&] (const auto& source) {
            // It starts again with other settings, but after the same message.
            const bool isKept = !config.sealed &&
            std::ranges::any_of (wanted, [&] (const SourceConfig* other) {
                return *other == source->state.config () &&
                StreamSource::consumerName (config, account, *other) ==
                source->state.consumerName ();
            });
            if (!isKept) {
                source->state.stop (!names.contains (source->state.consumerName ()));
            }
            return !isKept;
        });
        for (const auto* source : wanted) {
            if (!config.sealed && std::ranges::none_of (_sources, [source] (const auto& other) {
                    return other->state.config () == *source;
                })) {
                _sources.push_back (std::make_unique<Source> (*this, *source));
            }
        }
    }

    // Lets them do what is due, and comes back for the next one.
    void wakeSources () {
        const Timestamp now = currentTime ();
        Timestamp next      = INT64_MAX;
        bool isCaughtUp     = false;
        for (const auto& source : _sources) {
            isCaughtUp |= source->state.isCaughtUp ();
            if (!thread.stopping) {
                next = std::min (next, source->state.wake (now));
            }
        }
        isDirectMirror = isCaughtUp && _stream->config ().mirrorDirect;
        if (next == INT64_MAX || (_sourcesAt <= next && _sourcesAt > now)) {
            return;
        }
        constexpr int64_t SHORTEST = 1'000'000;
        const int64_t delay        = std::max (SHORTEST, next - now);
        _sourcesAt                 = now + delay;
        auto& timer =
        thread.timers.try_emplace (&_sources, thread.context).first->second;
        timer.expires_after (std::chrono::nanoseconds (delay));
        timer.async_wait ([weak = weak_from_this (), this] (const asio::error_code& error) {
            const auto self = weak.lock ();
            if (!self || error) {
                return;
            }
            const std::lock_guard lock (_mutex);
            _sourcesAt = INT64_MAX;
            if (_stream) {
                wakeSources ();
                thread.flush ();
            }
        });
    }

    // What new messages change.
    void afterStoring (Timestamp now) {
        // Usually there is a timer already. New messages can end before it.
        if (_stream && (_timerAt == INT64_MAX || _stream->nextExpiry () < _timerAt)) {
            expire (now);
        }
        if (_stream) {
            sendAbandoned ();
        }
        serve ();
    }

    void handleRequest (const InternalMessage& message);

    // What the consumers need.

    Reader findReader (std::string_view subject) override {
        return thread.findReader (_account, subject);
    }
    bool deliver (std::string_view to, const StoredMessage& message, std::string_view reply) override {
        _content = message.headers;
        _content += message.data;
        return thread.deliver (
        _account, to, message.subject, reply, _content, message.headers.size ());
    }
    bool hasListener (std::string_view subject, std::string_view group) const override {
        bool result = _account.subscribers ().hasSubscription (subject, group);
        if (group.empty ()) {
            // Another account can always be there.
            _account.matchServices (
            subject, [&result] (const ServiceImport*) { result = true; });
        }
        return result;
    }
    size_t maxPayload () const override {
        const int64_t max = _stream->config ().maxMessageSize;
        return max > 0 ? static_cast<size_t> (max) : _maxPayload;
    }
    void sendStatus (std::string_view to, std::string_view headers, std::string_view reply) override {
        thread.send (_account, to, headers, headers.size (), reply);
    }
    const std::string& accountName () const override {
        return _account.name ();
    }
    void sendEvent (std::string_view subject, const std::string& type, json fields) override {
        json event = makeEvent (type);
        event.update (fields);
        thread.send (_account, subject, toText (event));
    }

    // Clients ask for messages, or confirm them.
    void handleClient (const InternalMessage& message, Timestamp now) {
        const bool isAck   = message.subject.starts_with (ACK);
        const bool isFlow  = message.subject.starts_with (FLOW);
        const bool isReset = message.subject.starts_with (RESET);
        if (message.isDropped) {
            if (!message.reply.empty ()) {
                thread.refuse (_account, message.reply, json::object ());
            }
            return;
        }
        // After the name of the stream.
        std::string_view name = message.subject.substr (isAck ? ACK.size () :
        isFlow                                                ? FLOW.size () :
        isReset                                               ? RESET.size () :
                                                                PULL.size ());
        name.remove_prefix (name.find ('.') + 1);
        name = name.substr (0, name.find ('.'));
        if (!_consumers || !_consumers->find (name)) {
            // Not any more.
            if (!message.reply.empty () && !isReset) {
                thread.sendNoResponders (_account, message);
            }
        } else if (isFlow) {
            _consumers->answerFlowControl (name, message.subject, message.headers, now);
        } else if (isAck) {
            _consumers->acknowledge (
            name, message.subject, message.reply, message.data, now);
        } else if (isReset) {
            reset (message, name, now);
        } else if (!supportsRequiredLevel (message.headers)) {
            if (!message.reply.empty ()) {
                sendStatus (message.reply, "NATS/1.0 412 Required Api Level\r\n\r\n", {});
            }
        } else {
            _consumers->pull (name, message.reply, message.data, now);
        }
    }

    void reset (const InternalMessage& message, std::string_view name, Timestamp now) {
        if (message.reply.empty ()) {
            return;
        }
        json response;
        std::string headers;
        try {
            requireLevel (message.headers);
            response = resetConsumer (*_consumers, name, message.data, now);
            // Also when it has no value.
            if (message.headers.contains (fmt::format ("\r\n{}:", IDENTITY))) {
                headers = makeIdentity (_stream->identity ());
            }
        } catch (const JetStreamError& error) {
            response = { { "error", error }, { "reset_seq", 0 } };
        }
        response["type"] = std::string (API_TYPE) + "consumer_reset_response";
        thread.send (
        _account, message.reply, headers + toText (response), headers.size ());
    }

    void updateNames () {
        for (const auto& name : _consumers->takeChanges ()) {
            const Consumer* consumer = _consumers->find (name);
            {
                const std::lock_guard lock (_namesMutex);
                if (consumer) {
                    using enum ConsumerConfig::AckPolicy;
                    const auto& config = consumer->config ();
                    _names[name] = { config.ack != None && config.ack != FlowControl,
                        config.flowControl };
                } else {
                    _names.erase (name);
                }
            }
            if (!consumer) {
                _listeners.erase (name);
            } else if (_isStarted) {
                listen (name, consumer->config ());
            }
        }
    }

    void listen (const std::string& name, const ConsumerConfig& config) {
        if (!config.isPush ()) {
            return;
        }
        Listener& listener = _listeners[name];
        if (listener.watch && listener.subject == config.deliverSubject &&
        listener.group == config.deliverGroup) {
            return;
        }
        // When many come and go at the same time, looking once is enough.
        auto isChecking = std::make_shared<std::atomic<bool>> ();
        auto check      = [weak = std::weak_ptr (
                      std::static_pointer_cast<Host> (shared_from_this ())),
                     isChecking, name] {
            const auto self = weak.lock ();
            if (!self || isChecking->exchange (true)) {
                return;
            }
            asio::post (self->thread.context, [self, isChecking, name] {
                isChecking->store (false);
                const std::lock_guard lock (self->_mutex);
                if (self->_consumers) {
                    self->_consumers->checkListener (name, currentTime ());
                    self->serve ();
                    self->thread.flush ();
                }
            });
        };
        listener = { config.deliverSubject, config.deliverGroup,
            _account.subscribers ().watch (config.deliverSubject, config.deliverGroup, check) };
        // Somebody can have come just before that.
        check ();
    }

    // What the consumers did so far, for those who look at the stream now.
    bool settle (Timestamp now) {
        return _consumers && _consumers->settle (now);
    }

    // Lets the consumers work, and goes on later when there is more to do.
    void serve () {
        if (!_consumers) {
            return;
        }
        const Timestamp now = currentTime ();
        if (thread.stopping) {
            settle (now);
            return;
        }
        if (const auto inactive = _consumers->wake (now); !inactive.empty ()) {
            _consumers->removeInactive (inactive);
            updateNames ();
        }
        const bool canSend = _consumers->run (now);
        // Together with what they have sent, because each time writes to a file.
        if (settle (now) || canSend) {
            if (!std::exchange (_isServing, true)) {
                asio::post (thread.context, [self = shared_from_this (), this] {
                    _isServing = false;
                    startServing ();
                });
            }
            return;
        }
        // One that ends too early changes nothing, so it is only for less time.
        const Timestamp next = _consumers->nextWake ();
        if (next == INT64_MAX) {
            return;
        }
        if (next >= _serveAt && _serveAt > now) {
            return;
        }
        constexpr int64_t SHORTEST = 1'000'000, LONGEST = 3'600'000'000'000;
        const int64_t delay = std::clamp (next - now, SHORTEST, LONGEST);
        _serveAt            = now + delay;
        auto& timer =
        thread.timers.try_emplace (&_serveAt, thread.context).first->second;
        timer.expires_after (std::chrono::nanoseconds (delay));
        timer.async_wait ([weak = weak_from_this (), this] (const asio::error_code& error) {
            const auto self = weak.lock ();
            if (self && !error) {
                _serveAt = INT64_MAX;
                startServing ();
            }
        });
    }

    // Many clients read with these, so they do not go through the rest of the
    // API.
    void answerDirect (const InternalMessage& message) {
        if (message.reply.empty ()) {
            return;
        }
        if (message.isDropped) {
            thread.refuse (_account, message.reply, json::object ());
        } else if (!_stream ||
        !(directGetStream (message.subject) == _stream->config ().name ? allowsDirect : isDirectMirror)) {
            // Not any more.
            thread.sendNoResponders (_account, message);
        } else {
            answerDirectGet ({ message.subject, message.headers, message.data },
            _stream->config ().name, _stream->messages (), _maxAnswer,
            [this, &message] (std::string_view headers, std::string_view data) {
                _content = headers;
                _content += data;
                thread.send (_account, message.reply, _content, headers.size ());
            });
        }
    }

    void store (const InternalMessage& message, Timestamp now) {
        const bool wantsAnswer = !message.reply.empty () && !_stream->config ().noAck;
        if (message.isDropped) {
            if (wantsAnswer) {
                thread.refuse (_account, message.reply,
                { { "stream", _stream->config ().name }, { "seq", 0 } });
            }
            return;
        }
        auto result = _stream->publish (
        message.subject, message.headers, message.data, now, message.reply);
        const bool isAnswered = result && result->isAnswered;
        if (!_stream->needsFlush ()) {
            sendCopies ();
        }
        const std::string_view reply = wantsAnswer && !isAnswered ? message.reply : "";
        if (reply.empty () && !(result && result->republication)) {
            return;
        }
        if (_stream->needsFlush ()) {
            _waiting.push_back ({ reply, std::move (result) });
        } else {
            answer (reply, result);
        }
    }

    // Writes all new messages, and only then tells their publishers. False when
    // that does not work.
    bool confirm () {
        if (!_stream || !_stream->needsFlush ()) {
            return true;
        }
        const auto failure = _stream->flush ();
        sendCopies ();
        for (auto& [reply, result] : _waiting) {
            // Also duplicates of those that are lost.
            if (failure && result && result->sequence >= failure->sequence) {
                result = std::unexpected (failure->error);
            }
            answer (reply, result);
        }
        _waiting.clear ();
        return !failure;
    }

    void sendCopies () {
        for (const auto& copy : _stream->takeRepublications ()) {
            thread.send (_account, copy->subject, copy->content, copy->headerSize);
        }
        for (const auto& answer : _stream->takeAnswers ()) {
            thread.send (_account, answer.reply, answer.content);
        }
    }

    // Tells others about batches that will never be stored.
    void sendAbandoned () {
        const std::string& name = _stream->config ().name;
        for (const auto& [id, reason] : _stream->takeAbandoned ()) {
            sendEvent (fmt::format ("{}BATCH_ABANDONED.{}", STREAM_ADVISORY, name),
            "advisory.v1.stream_batch_abandoned",
            { { "stream", name }, { "batch", id }, { "reason", reason } });
        }
    }

    void answer (std::string_view reply,
    const std::expected<PublishResult, JetStreamError>& result) {
        if (result && result->republication) {
            const auto& copy = *result->republication;
            thread.send (_account, copy.subject, copy.content, copy.headerSize);
        }
        if (reply.empty ()) {
            return;
        }
        if (result && result->isStaged) {
            thread.send (_account, reply, "");
            return;
        }
        thread.send (_account, reply,
        result ? fmt::format ("{}{}{}}}", _answerStart, result->sequence,
                 result->isDuplicate ? ",\"duplicate\": true" :
                 result->details     ? std::string_view (*result->details) :
                                       "") :
                 toText ({ { "error", result.error () },
                 { "stream", _stream->config ().name }, { "seq", 0 } }));
    }

    void expire (Timestamp now) {
        _stream->runSchedules (now);
        confirm ();
        const auto next = _stream->expire (now);
        sendCopies ();
        sendAbandoned ();
        _timerAt = next && !thread.stopping ? *next : INT64_MAX;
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

JetStream::Impl::Link::Link (std::shared_ptr<Host> host, StreamSource* source, size_t maxQueued)
: Receiver (host->thread, { maxQueued }), _host (host), _source (source) {
}

void JetStream::Impl::Link::process (std::string_view messages) {
    if (const auto host = _host.lock ()) {
        host->receive (*this, _source, messages);
    }
}

// An account and its streams.
class JetStream::Impl::Tenant : public Receiver, public RequestRouter {
    public:
    Tenant (Impl& impl, Account& account)
    : Receiver (impl.manager (), { impl._settings.maxQueuedRequests, this }),
      account (account),
      isEnabled (account.jetStream () ||
      (impl._isOnlyAccount && account.name () == Accounts::GLOBAL)),
      _impl (impl) {
        if (account.jetStream ()) {
            limits = *account.jetStream ();
        }
        memory.max  = limits.maxMemory;
        storage.max = limits.maxStorage;
        account.subscribers ().subscribe (output, { std::string (API) + ">", "", "1" });
        account.subscribers ().subscribe (output, { std::string (ACK) + ">", "", "2" });
        account.subscribers ().subscribe (output, { std::string (FLOW) + ">", "", "3" });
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
    std::optional<Target> findTarget (std::string_view subject) const override {
        if (subject.starts_with (ACK)) {
            // The names, and five numbers.
            return findConsumer (subject.substr (ACK.size ()), 5, Host::Kind::Ack);
        }
        if (subject.starts_with (FLOW)) {
            return findConsumer (subject.substr (FLOW.size ()), 1, Host::Kind::FlowControl);
        }
        if (subject.starts_with (RESET)) {
            // Like in nats-server, nobody answers when there is no such consumer.
            return findConsumer (subject.substr (RESET.size ()), 0, Host::Kind::Pull)
            .value_or (Target{});
        }
        if (subject.starts_with (PULL)) {
            return findConsumer (subject.substr (PULL.size ()), 0, Host::Kind::Pull);
        }
        constexpr std::string_view CONSUMER_API = "$JS.API.CONSUMER.";
        if (subject.starts_with (CONSUMER_API)) {
            const auto tokens = splitTokens (subject.substr (CONSUMER_API.size ()));
            // Only one of them has another word before the stream.
            const size_t index = tokens[0] == "DURABLE" ? 2 : 1;
            const auto host = tokens.size () > index ? find (tokens[index]) : nullptr;
            return host ? Target{ host->target () } : Target{};
        }
        if (subject.starts_with (DIRECT_GET.substr (0, DIRECT_GET.size () - 1))) {
            if (!subject.starts_with (DIRECT_GET)) {
                return std::nullopt;
            }
            const auto name = directGetStream (subject);
            auto host       = find (name);
            if (!host || !host->allowsDirect) {
                // In nats-server, all of them share the requests. The stream
                // itself always knows more.
                host = findMirror (name);
            }
            return host ? std::optional (Target{ host->target (), false }) : std::nullopt;
        }
        for (const std::string_view action :
        { "INFO.", "PURGE.", "MSG.GET.", "MSG.DELETE.", "SNAPSHOT." }) {
            std::string_view rest = subject.substr (API.size ());
            if (rest.starts_with (STREAM_API) &&
            rest.substr (STREAM_API.size ()).starts_with (action)) {
                const auto host =
                find (rest.substr (STREAM_API.size () + action.size ()));
                return host ? Target{ host->target () } : Target{};
            }
        }
        return Target{};
    }

    std::shared_ptr<Host> find (std::string_view name) const {
        const std::shared_lock lock (_mutex);
        const auto it = streams.find (name);
        return it == streams.end () ? nullptr : it->second;
    }
    // One that can answer for this stream, or null.
    std::shared_ptr<Host> findMirror (std::string_view origin) const {
        const std::shared_lock lock (_mutex);
        const auto [begin, end] = _mirrors.equal_range (origin);
        for (auto it = begin; it != end; ++it) {
            if (it->second->isDirectMirror) {
                return it->second;
            }
        }
        return nullptr;
    }
    void add (std::string_view name, std::shared_ptr<Host> host) {
        const std::lock_guard lock (_mutex);
        if (const auto& mirror = host->config ().mirror) {
            _mirrors.emplace (mirror->name, host);
        }
        streams.emplace (name, std::move (host));
    }
    // It is a stream of its own now.
    void promote (const std::shared_ptr<Host>& host) {
        const std::lock_guard lock (_mutex);
        std::erase_if (
        _mirrors, [&host] (const auto& entry) { return entry.second == host; });
    }
    void remove (std::string_view name) {
        const std::lock_guard lock (_mutex);
        const auto it = streams.find (name);
        std::erase_if (_mirrors,
        [it] (const auto& entry) { return entry.second == it->second; });
        streams.erase (it);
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
    // Only for the manager, until something changes.
    StreamLookup lookup () const {
        return [this] (std::string_view name) -> const StreamConfig* {
            const auto it = streams.find (name);
            return it == streams.end () ? nullptr : &it->second->config ();
        };
    }
    // How many restores are not finished. Only for the manager.
    size_t restores{};

    size_t consumerCount () const {
        size_t result = 0;
        for (const auto& [name, host] : streams) {
            result += host->consumerCount ();
        }
        return result;
    }

    private:
    Impl& _impl;
    // For changes, and for reading on other threads.
    mutable std::shared_mutex _mutex;
    // By the names of their origins.
    std::multimap<std::string, std::shared_ptr<Host>, std::less<>> _mirrors;

    // Nothing when nobody has the consumer, or with another count of tokens
    // after its name.
    std::optional<Target>
    findConsumer (std::string_view names, ptrdiff_t others, Host::Kind kind) const {
        const size_t dot = names.find ('.');
        if (dot == std::string_view::npos || std::ranges::count (names, '.') != others + 1) {
            return std::nullopt;
        }
        const auto host           = find (names.substr (0, dot));
        std::string_view consumer = names.substr (dot + 1);
        consumer                  = consumer.substr (0, consumer.find ('.'));
        return host && host->accepts (consumer, kind) ?
        std::optional (Target{ host->target (), false }) :
        std::nullopt;
    }
};

void JetStream::Impl::Host::handleRequest (const InternalMessage& message) {
    _tenant.handle (thread, message);
}

// Sends the backup of a stream to a client. Runs on the thread of the stream.
class JetStream::Impl::Backup : public Receiver {
    public:
    struct Settings {
        std::string stream;
        std::string subject;
        size_t chunkSize;
        // How many chunks can wait for a confirmation.
        size_t window;
        std::chrono::milliseconds maxPause;
    };

    Backup (std::shared_ptr<Host> host,
    std::shared_ptr<Tenant> tenant,
    Settings settings,
    StreamBackup backup,
    json client)
    : Receiver (host->thread, { 1024 * 1024 }), _host (std::move (host)),
      _tenant (std::move (tenant)), _settings (std::move (settings)),
      _backup (std::move (backup)), _free (_settings.window) {
        _event = { { "stream", _settings.stream },
            { "start", formatTime (_start) }, { "client", std::move (client) } };
        _confirmations =
        fmt::format ("$JS.SNAPSHOT.ACK.{}.{}", _settings.stream, randomId ());
    }

    void start () {
        account ().subscribers ().subscribe (
        { shared_from_this (), output.get () }, { _confirmations + ".>", "", "1" });
        proceed ();
    }

    void process (std::string_view messages) override {
        while (!messages.empty ()) {
            InternalMessage::read (messages);
            _free = std::min (_free + 1, _settings.window);
        }
        proceed ();
    }

    private:
    const std::shared_ptr<Host> _host;
    const std::shared_ptr<Tenant> _tenant;
    const Settings _settings;
    StreamBackup _backup;
    std::string _confirmations;
    json _event;
    const Timestamp _start = currentTime ();
    size_t _free;
    size_t _sent{};
    bool _isPosted{};
    bool _isFinished{};

    Account& account () const;

    // One chunk at a time, so that the streams of this thread can go on.
    void proceed () {
        if (_isFinished || _isPosted) {
            return;
        }
        if (!thread.isWanted (account (), _settings.subject)) {
            // Can come a bit later.
            const auto patience =
            std::min (_settings.maxPause, std::chrono::milliseconds (2000));
            if (_sent > 0 ||
            currentTime () - _start > std::chrono::nanoseconds (patience).count ()) {
                finish ("no interest", "408 No Interest");
            } else {
                wait (patience / 40, [this] { proceed (); });
            }
            return;
        }
        if (_free == 0) {
            return;
        }
        std::string chunk;
        try {
            if (!_host->use ([this, &chunk] (Stream& stream) {
                    chunk = _backup.next (stream);
                })) {
                throw std::runtime_error ("stream was deleted");
            }
        } catch (const std::runtime_error& error) {
            finish (error.what (), std::string ("500 ") + error.what ());
            return;
        }
        if (chunk.size () < _settings.chunkSize) {
            if (!chunk.empty ()) {
                thread.send (account (), _settings.subject, chunk);
            }
            finish ("", _sent > 0 ? "204" : "");
            return;
        }
        _free--;
        _sent++;
        thread.publishRequest (account (), _settings.subject,
        fmt::format ("{}.{}.{}", _confirmations, chunk.size (), _sent), chunk);
        thread.flush ();
        wait (_settings.maxPause,
        [this] { finish ("no flow response", "408 No Flow Response"); });
        _isPosted = true;
        asio::post (thread.context, [self = shared_from_this (), this] {
            _isPosted = false;
            proceed ();
        });
    }

    template <typename Work>
    void wait (std::chrono::milliseconds time, Work work) {
        if (thread.stopping) {
            return;
        }
        auto& timer = thread.timers.try_emplace (this, thread.context).first->second;
        timer.expires_after (time);
        timer.async_wait ([weak = weak_from_this (), work] (const asio::error_code& error) {
            const auto self = weak.lock ();
            if (self && !error) {
                work ();
            }
        });
    }

    void finish (const std::string& error, const std::string& status) {
        if (_isFinished) {
            return;
        }
        _isFinished     = true;
        const auto self = shared_from_this ();
        thread.timers.erase (this);
        account ().subscribers ().removeClient (*output);
        const std::string headers = status.empty () ? "" : "NATS/1.0 " + status + "\r\n\r\n";
        thread.send (account (), _settings.subject, headers, headers.size ());
        json event = makeEvent ("advisory.v1.snapshot_complete");
        event.update (_event);
        event["end"] = formatTime (currentTime ());
        if (!error.empty ()) {
            spdlog::warn ("The backup of stream {} failed: {}", _settings.stream, error);
            event["error"] = error;
        }
        sendStreamEvent (thread, *_tenant, event, "SNAPSHOT_COMPLETE");
        thread.flush ();
    }
};

Account& JetStream::Impl::Backup::account () const {
    return _tenant->account;
}

// Gets the backup of a stream from a client. Nobody sees the stream until it is
// complete. Runs on the thread that the stream will have.
class JetStream::Impl::Restore : public Receiver {
    public:
    Restore (Impl& impl, Thread& thread, std::shared_ptr<Tenant> tenant, StreamConfig config, json client)
    : Receiver (thread, { impl._settings.maxQueued }),
      subject (fmt::format ("$JS.SNAPSHOT.RESTORE.{}.{}", config.name, randomId ())),
      _impl (impl), _tenant (std::move (tenant)), _name (config.name),
      _directory (impl.temporaryDirectory ()),
      _restore (
      std::in_place,
      [this, config = std::move (config)] {
          _isInFiles = config.storage == StreamConfig::Storage::File;
          return _impl.makeStream (*_tenant, config, _directory);
      },
      impl._settings.maxPayload,
      _tenant->limits) {
        _event = { { "stream", _name }, { "start", formatTime (currentTime ()) },
            { "client", std::move (client) } };
    }

    void start () {
        _tenant->account.subscribers ().subscribe (
        { shared_from_this (), output.get () }, { subject, "", "1" });
        asio::post (
        thread.context, [self = shared_from_this (), this] { wait (); });
    }

    void process (std::string_view messages) override {
        while (!messages.empty () && !_isFinished) {
            const auto message = InternalMessage::read (messages);
            _waitingSize += sizeof (Part) + message.reply.size () + message.data.size ();
            if (message.reply.empty ()) {
                finish ("", "every part needs a reply subject");
            } else if (message.isDropped || _waitingSize > _impl._settings.maxQueued) {
                finish (message.reply, "too many parts at once");
            } else {
                _parts.push_back (
                { std::string (message.reply), std::string (message.data) });
            }
        }
        proceed ();
    }

    // When no thread runs any more.
    void drop () {
        _restore.reset ();
        _stream.reset ();
    }

    const std::string subject;

    private:
    Impl& _impl;
    const std::shared_ptr<Tenant> _tenant;
    const std::string _name;
    const std::filesystem::path _directory;
    bool _isInFiles{};
    std::optional<StreamRestore> _restore;
    // Once it is complete.
    std::unique_ptr<Stream> _stream;
    std::optional<JetStreamError> _error;
    json _event;
    size_t _bytes{};
    bool _isFinished{};
    struct Part {
        std::string reply;
        // Empty at the end.
        std::string data;
    };
    // Those that are not done.
    std::deque<Part> _parts;
    size_t _waitingSize{};
    // Whether the first one is in _restore.
    bool _isAdded{};
    bool _isPosted{};

    // Only a bit at a time, so that the streams of this thread can go on: a
    // small part can become a lot of data.
    void proceed () {
        while (!_isPosted && !_isFinished && !_parts.empty ()) {
            Part& part = _parts.front ();
            if (part.data.empty ()) {
                complete (part.reply);
                return;
            }
            if (!std::exchange (_isAdded, true)) {
                _bytes += part.data.size ();
                if (_restore) {
                    _restore->add (part.data);
                }
            }
            if (hasMore ()) {
                _isPosted = true;
                asio::post (thread.context, [self = shared_from_this (), this] {
                    _isPosted = false;
                    proceed ();
                    thread.flush ();
                });
                return;
            }
            // Also after an error. The client gets that at the end.
            thread.send (_tenant->account, part.reply, "");
            _waitingSize -= sizeof (Part) + part.reply.size () + part.data.size ();
            _isAdded = false;
            _parts.pop_front ();
            wait ();
        }
    }

    bool hasMore () {
        try {
            return _restore && _restore->proceed ();
        } catch (const JetStreamError& error) {
            _error = error;
            // The client can take its time until the end.
            _restore.reset ();
            deleteFiles ();
            return false;
        }
    }

    void deleteFiles () {
        if (std::exchange (_isInFiles, false)) {
            _impl.deleteLater (_directory);
        }
    }

    // Everything is there.
    void complete (std::string reply) {
        stopListening ();
        try {
            if (_error) {
                throw *_error;
            }
            _stream = _restore->finish (currentTime ());
        } catch (const JetStreamError& error) {
            respond (reply, std::unexpected (error));
            return;
        }
        _stream->startSync ();
        // Comes after everything that the stream has started there.
        asio::post (_impl._background, [self = shared_from_this (), this, reply] {
            asio::post (thread.context, [self, this, reply] {
                try {
                    if (_stream) {
                        _stream->finishSync ();
                        asio::post (_impl.manager ().context,
                        [self, this, reply] { place (reply); });
                    }
                } catch (const JetStreamError& error) {
                    respond (reply, std::unexpected (error));
                }
            });
        });
    }

    // Runs on the manager.
    void place (const std::string& reply) {
        if (!_stream) {
            return;
        }
        try {
            json result = _impl.finishRestore (*_tenant, thread, _stream);
            _isInFiles  = false;
            respond (reply, std::move (result));
        } catch (const JetStreamError& error) {
            respond (reply, std::unexpected (error));
        }
    }

    void finish (std::string_view reply, const std::string& error) {
        stopListening ();
        respond (std::string (reply),
        std::unexpected (JetStreamError (500, 10062, "restore failed: " + error)));
    }

    void stopListening () {
        _isFinished = true;
        _parts.clear ();
        thread.timers.erase (this);
        _tenant->account.subscribers ().removeClient (*output);
    }

    // An error needs std::unexpected, because it can also become JSON.
    void respond (const std::string& reply, std::expected<json, JetStreamError> result);

    void wait () {
        if (thread.stopping || _isFinished) {
            return;
        }
        auto& timer = thread.timers.try_emplace (this, thread.context).first->second;
        timer.expires_after (_impl._settings.maxPause);
        timer.async_wait ([weak = weak_from_this (), this] (const asio::error_code& error) {
            const auto self = weak.lock ();
            if (!self || error || _isFinished) {
                return;
            }
            if (_parts.empty ()) {
                finish ("", "the client has stopped sending");
            } else {
                // Not the fault of the client.
                wait ();
            }
        });
    }
};

void JetStream::Impl::Restore::respond (const std::string& reply,
std::expected<json, JetStreamError> result) {
    // Everything that is left goes on the manager, which every way ends on.
    asio::post (_impl.manager ().context,
    [self = shared_from_this (), this, reply, result = std::move (result)] {
        Thread& manager = _impl.manager ();
        _tenant->restores--;
        if (!result) {
            spdlog::warn ("Restoring stream {} has failed: {}", _name,
            result.error ().what ());
        }
        json event = makeEvent ("advisory.v1.restore_complete");
        event.update (_event);
        event["end"]   = formatTime (currentTime ());
        event["bytes"] = _bytes;
        sendStreamEvent (manager, *_tenant, event, "RESTORE_COMPLETE");
        if (!reply.empty ()) {
            json response = result ? *result : json::object ();
            if (!result) {
                response["error"] = result.error ();
            }
            response["type"] = std::string (API_TYPE) + "stream_create_response";
            manager.send (_tenant->account, reply, toText (response));
        }
        manager.flush ();
        drop ();
        deleteFiles ();
    });
}

JetStream::Impl::Impl (Accounts& accounts,
const JetStreamSettings& settings,
std::string serverName,
std::span<const StorageThread> threads)
: _settings (settings), _serverName (std::move (serverName)),
  _isOnlyAccount (accounts.hasOnlyGlobal ()) {
    _memory.usage.max = settings.maxMemory;
    _batches->limits  = settings.batches;
    // A whole one must also fit into a file of a stream.
    _batches->maxSize = std::min<size_t> (settings.maxQueued, 1024 * 1024 * 1024);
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
    if (std::filesystem::create_directories (_directory)) {
        syncDirectory (_directory.parent_path ());
    }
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
                // Not later: a client can create it again.
                std::error_code error;
                std::filesystem::remove_all (entry.path (), error);
                if (error) {
                    spdlog::warn ("can not delete {}: {}",
                    entry.path ().string (), error.message ());
                }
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
        if (!stream) {
            _broken.emplace_back (tenant->account.name (),
            fromFileName (directory.filename ().string ()));
        }
        if (stream && tenant->find (stream->config ().name)) {
            spdlog::error (
            "{} has the same stream as another directory", directory.string ());
        } else if (stream) {
            Thread& thread  = nextThread ();
            const auto host = addStream (*tenant, thread, std::move (stream));
            asio::post (thread.context, [host] {
                host->startTimer ();
                host->startSources ();
            });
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
    thread, tenant, tenant.account, std::move (stream), _batches, _settings);
    tenant.add (config.name, host);
    // Whoever hears about the stream can use it, so this comes before.
    host->subscribe (config.subjects);
    host->start ();
    return host;
}

JetStream::Impl::~Impl () {
    // What is left in the queues of the threads can keep them alive for longer.
    for (const auto& tenant : _tenants) {
        for (const auto& [name, host] : tenant->streams) {
            host->drop ();
            tenant->promote (host);
        }
        tenant->streams.clear ();
    }
    for (const auto& weak : _restores) {
        if (const auto restore = weak.lock ()) {
            restore->drop ();
        }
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
        const std::string headers =
        request.responseHeaders && !isError ? *request.responseHeaders : "";
        thread.send (tenant.account, request.reply, headers + text, headers.size ());
    }
    if (request.isQuiet && !isError) {
        return;
    }
    tenant.requests++;
    tenant.errors += isError ? 1 : 0;
    if (thread.isWanted (tenant.account, API_ADVISORY)) {
        json event        = makeEvent ("advisory.v1.api_audit");
        event["server"]   = _serverName;
        event["client"]   = parseSender (request);
        event["subject"]  = request.subject;
        event["response"] = text;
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
            if (!host->useConsumers (
                [&result, &work, &host] (Consumers& consumers, Stream& stream) {
                    if constexpr (std::is_invocable_v<Work&, Consumers&, Stream&>) {
                        result = work (consumers, stream);
                    } else if constexpr (std::is_invocable_v<Work&, Consumers&,
                                         Stream&, const std::shared_ptr<Host>&>) {
                        result = work (consumers, stream, host);
                    } else {
                        result = work (stream);
                    }
                })) {
                throw JetStreamError::streamNotFound ();
            }
            return result;
        });
        host->startServing ();
    });
}

// What every request needs.
void JetStream::Impl::checkCommon (const Request& request) const {
    requireLevel (request.headers);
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
        handleConsumer (thread, std::move (request), rest.subspan (1));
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
        passOn ("stream_snapshot", json::object (),
        [&] { startBackup (thread, request, name); });
    } else if (is ({ "RESTORE" }, 1)) {
        request.emptyResponse = { { "deliver_subject", "" } };
        answer ("stream_restore", [&] { return startRestore (request, name); });
    } else if (is ({ "LEADER", "STEPDOWN" }, 1) || is ({ "PEER", "REMOVE" }, 1)) {
        answer (tokens[0] == "PEER" ? "stream_remove_peer" : "stream_leader_stepdown",
        [] () -> json {
            throw JetStreamError (503, 10010, "JetStream clustering support required");
        });
    }
}

void JetStream::Impl::handleConsumer (Thread& thread,
Request request,
std::span<const std::string_view> tokens) {
    const auto action = tokens[0];
    const auto answer = [this, &thread, &request] (std::string type, auto&& work) {
        request.type = std::move (type);
        try {
            work ();
        } catch (const JetStreamError& error) {
            respond (thread, request, [&error] () -> json { throw error; });
        }
    };

    if ((action == "CREATE" && tokens.size () >= 2) ||
    (action == "DURABLE" && tokens.size () == 4 && tokens[1] == "CREATE")) {
        answer ("consumer_create", [&] {
            auto wanted = readConsumerRequest (request.body, _settings.strict);
            checkCommon (request);
            checkSubject (wanted, tokens);
            wanted.identity          = findHeader (request.headers, IDENTITY);
            const std::string stream = wanted.stream;
            const auto headers       = std::make_shared<std::string> ();
            request.responseHeaders  = headers;
            withStream (thread, request, stream,
            [wanted = std::move (wanted), tenant = request.tenant, headers] (
            Consumers& consumers, const Stream& stream) mutable {
                const std::string identity = stream.identity ();
                if (prepareSourcing (wanted, stream.config (), identity)) {
                    *headers = makeIdentity (identity);
                }
                return createConsumer (consumers, stream.config (),
                tenant->limits, wanted, currentTime ());
            });
        });
    } else if ((action == "NAMES" || action == "LIST") && tokens.size () == 2) {
        const bool onlyNames  = action == "NAMES";
        request.emptyResponse = { { "total", 0 }, { "offset", 0 },
            { "limit", 0 }, { "consumers", json::array () } };
        answer (onlyNames ? "consumer_names" : "consumer_list", [&] {
            checkCommon (request);
            const json body = parseRequest (onlyJson (request.body));
            JsonObject fields (body, "JSApiConsumersRequest");
            int64_t offset = 0;
            fields.read ("offset", offset);
            fields.finish (_settings.strict);
            withStream (thread, request, tokens[1],
            [onlyNames, offset] (Consumers& consumers, const Stream&) {
                return listConsumers (consumers, onlyNames, offset, currentTime ());
            });
        });
    } else if ((action == "INFO" || action == "DELETE") && tokens.size () == 3) {
        const bool isInfo = action == "INFO";
        answer (isInfo ? "consumer_info" : "consumer_delete", [&] {
            if (!isInfo) {
                checkCommon (request);
            }
            if (!isEmptyRequest (request.body)) {
                throw JetStreamError (400, 10038, "expected an empty request payload");
            }
            checkCommon (request);
            withStream (thread, request, tokens[1],
            [isInfo, name = std::string (tokens[2])] (Consumers& consumers, const Stream&) {
                return isInfo ? consumerInfo (consumers, name, currentTime ()) :
                                deleteConsumer (consumers, name);
            });
        });
    } else if (action == "LEADER" && tokens.size () == 4 && tokens[1] == "STEPDOWN") {
        answer ("consumer_leader_stepdown", [&] {
            checkCommon (request);
            throw JetStreamError (503, 10010, "JetStream clustering support required");
        });
    } else if (action == "PAUSE" && tokens.size () == 3) {
        request.emptyResponse = { { "paused", false }, { "pause_until", NO_TIME } };
        answer ("consumer_pause", [&] {
            const json body = parseRequest (onlyJson (request.body));
            JsonObject fields (body, "JSApiConsumerPauseRequest");
            std::optional<Timestamp> until;
            fields.read ("pause_until", until);
            fields.finish (_settings.strict);
            checkCommon (request);
            withStream (thread, request, tokens[1],
            [until = withoutZero (until), name = std::string (tokens[2])] (
            Consumers& consumers, const Stream&) {
                return pauseConsumer (consumers, name, until, currentTime ());
            });
        });
    } else if (action == "UNPIN" && tokens.size () == 3) {
        answer ("consumer_unpin", [&] {
            requireLevel (request.headers);
            const json body = parseRequest (request.body);
            JsonObject fields (body, "JSApiConsumerUnpinRequest");
            std::string group;
            // Ignores unknown fields, also with `strict`, like nats-server.
            fields.read ("group", group);
            if (group.empty ()) {
                throw JetStreamError::invalidJson (
                "consumer group not specified");
            }
            checkPriorityGroup (group);
            checkCommon (request);
            withStream (thread, request, tokens[1],
            [group, name = std::string (tokens[2])] (Consumers& consumers,
            const Stream&) { return unpinConsumer (consumers, name, group); });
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
        { "consumers", tenant.consumerCount () },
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

void JetStream::Impl::describe (Query query, std::function<void (json)> done) {
    asio::post (manager ().context,
    [this, query = std::move (query), done = std::move (done)] {
        // One for each stream, filled in by its thread.
        struct Part {
            std::shared_ptr<Host> host;
            json stream;
            uint64_t messages{};
            uint64_t bytes{};
            uint64_t consumers{};
        };
        struct Report {
            json all = json::object ();
            std::vector<Part> parts;
            std::atomic<size_t> missing;
            std::function<void (json)> done;
            Query query;

            void finish () {
                uint64_t messages  = 0;
                uint64_t bytes     = 0;
                uint64_t consumers = 0;
                auto next          = parts.begin ();
                for (const auto& part : parts) {
                    messages += part.messages;
                    bytes += part.bytes;
                    consumers += part.consumers;
                }
                // The first parts are those of the shown accounts, in order.
                for (auto& account : all["account_details"]) {
                    if (!account.contains ("stream_detail")) {
                        continue;
                    }
                    json streams = json::array ();
                    for (size_t i = account["stream_detail"].size (); i > 0; i--, next++) {
                        // Null when it was deleted meanwhile.
                        if (!next->stream.is_null ()) {
                            streams.push_back (std::move (next->stream));
                        }
                    }
                    account["stream_detail"] = std::move (streams);
                }
                if (all["account_details"].empty ()) {
                    all.erase ("account_details");
                }
                all["messages"]  = messages;
                all["bytes"]     = bytes;
                all["consumers"] = consumers;
                done (std::move (all));
            }
        };
        const auto report = std::make_shared<Report> ();
        report->done      = done;
        report->query     = query;
        json& all         = report->all;

        // By name, because the accounts are in a map.
        std::vector<const Tenant*> enabled;
        uint64_t requests = 0;
        uint64_t errors   = 0;
        for (const auto& tenant : _tenants) {
            if (tenant->isEnabled) {
                enabled.push_back (tenant.get ());
            }
            requests += tenant->requests;
            errors += tenant->errors;
        }
        const auto wanted = std::ranges::find_if (enabled, [&query] (const Tenant* tenant) {
            return tenant->account.name () == query.account;
        });
        std::vector<const Tenant*> shown;
        if (wanted != enabled.end ()) {
            shown.push_back (*wanted);
        } else if (query.accounts) {
            for (size_t i = query.offset;
                 i < enabled.size () && shown.size () < query.limit; i++) {
                shown.push_back (enabled[i]);
            }
        }

        const auto usedOf = [] (const StorageUsage& usage) {
            return std::max<int64_t> (0, usage.used);
        };
        size_t streams         = 0;
        all["account_details"] = json::array ();
        for (const Tenant* tenant : shown) {
            const auto limit = [] (const std::optional<int64_t>& value) {
                return value ? static_cast<uint64_t> (*value) : UINT64_MAX;
            };
            json details{ { "name", tenant->account.name () },
                { "id", tenant->account.name () }, { "memory", usedOf (tenant->memory) },
                { "storage", usedOf (tenant->storage) },
                { "reserved_memory", limit (tenant->limits.maxMemory) },
                { "reserved_storage", limit (tenant->limits.maxStorage) },
                { "accounts", 0 }, { "ha_assets", 0 },
                { "api",
                { { "level", 0 }, { "total", tenant->requests.load () },
                { "errors", tenant->errors.load () } } } };
            if (query.streams) {
                details["stream_detail"] = json::array ();
                for (const auto& [name, host] : tenant->streams) {
                    details["stream_detail"].push_back (nullptr);
                    report->parts.push_back ({ host, nullptr });
                }
            }
            all["account_details"].push_back (std::move (details));
        }
        const size_t detailed = report->parts.size ();
        for (const Tenant* tenant : enabled) {
            streams += tenant->streams.size ();
            if (!query.streams || !std::ranges::contains (shown, tenant)) {
                for (const auto& [name, host] : tenant->streams) {
                    report->parts.push_back ({ host, nullptr });
                }
            }
        }
        all["memory"]           = usedOf (_memory.usage);
        all["storage"]          = usedOf (_storage.usage);
        all["reserved_memory"]  = _memory.reserved;
        all["reserved_storage"] = _storage.reserved;
        all["accounts"]         = enabled.size ();
        all["ha_assets"]        = 0;
        all["api"] = { { "level", JETSTREAM_API_LEVEL }, { "total", requests },
            { "errors", errors } };
        all["config"] = { { "max_memory", *_memory.usage.max },
            { "max_storage", *_storage.usage.max }, { "store_dir", _directory.string () },
            { "sync_interval", _settings.syncInterval.count () },
            { "strict", _settings.strict } };
        if (_settings.syncAlways) {
            all["config"]["sync_always"] = true;
        }
        all["limits"]  = json::object ();
        all["streams"] = streams;
        all["total"]   = enabled.size ();

        // One more, so that this ends also without any streams.
        report->missing = report->parts.size () + 1;
        const auto end  = [report] {
            if (--report->missing == 0) {
                report->finish ();
            }
        };
        for (size_t i = 0; i < report->parts.size (); i++) {
            const auto& host = report->parts[i].host;
            asio::post (host->thread.context, [this, report, end, i, hasDetails = i < detailed] {
                Part& part = report->parts[i];
                part.host->useConsumers ([&] (Consumers& consumers, Stream& stream) {
                    fillIn (part.stream, hasDetails ? &report->query : nullptr,
                    consumers, stream, part.messages, part.bytes);
                    part.consumers = consumers.names ().size ();
                });
                part.host->startServing ();
                end ();
            });
        }
        end ();
    });
}

void JetStream::Impl::findProblems (HealthQuery query,
std::function<void (std::vector<Problem>)> done) {
    asio::post (manager ().context,
    [this, query = std::move (query), done = std::move (done)] {
        std::vector<Problem> problems;
        const auto add = [&] (int status, const char* type, std::string text) {
            problems.push_back ({ status, type, query.account, query.stream,
            query.consumer, std::move (text) });
        };
        const auto tenant = std::ranges::find_if (_tenants, [&query] (const auto& entry) {
            return entry->isEnabled && entry->account.name () == query.account;
        });
        if (!query.account.empty () && tenant == _tenants.end ()) {
            add (404, "ACCOUNT",
            fmt::format ("JetStream account \"{}\" not found", query.account));
            problems.back ().stream = problems.back ().consumer = "";
            done (std::move (problems));
            return;
        }
        for (const auto& [account, stream] : _broken) {
            if ((query.account.empty () || account == query.account) &&
            (query.stream.empty () || stream == query.stream)) {
                problems.push_back ({ 503, "STREAM", account, stream, "",
                fmt::format (
                "JetStream stream '{} > {}' could not be recovered", account, stream) });
            }
        }
        if (query.stream.empty () || !problems.empty ()) {
            done (std::move (problems));
            return;
        }
        const auto host = (*tenant)->find (query.stream);
        if (!host) {
            add (404, "STREAM",
            fmt::format ("JetStream stream \"{}\" not found on account \"{}\"",
            query.stream, query.account));
            problems.back ().consumer = "";
        } else if (!query.consumer.empty () &&
        !host->accepts (query.consumer, Host::Kind::Pull)) {
            add (404, "CONSUMER",
            fmt::format ("JetStream consumer \"{}\" not found for stream "
                         "\"{}\" on account \"{}\"",
            query.consumer, query.stream, query.account));
        }
        done (std::move (problems));
    });
}

// The numbers, and with a query everything that it asks for.
void JetStream::Impl::fillIn (json& target,
const Query* query,
Consumers& consumers,
Stream& stream,
uint64_t& messages,
uint64_t& bytes) const {
    const Timestamp now = currentTime ();
    json info           = stream.info (false, now);
    messages            = info["state"]["messages"];
    bytes               = info["state"]["bytes"];
    if (!query) {
        return;
    }
    info["name"]    = stream.config ().name;
    info["cluster"] = { { "leader", _serverName } };
    info.erase ("ts");
    if (!query->config) {
        info.erase ("config");
    }
    if (query->consumers) {
        const auto add = [&] (const char* list, const std::vector<std::string>& names) {
            for (const auto& name : names) {
                json consumer = consumers.info (name, false, now);
                if (!query->config) {
                    consumer.erase ("config");
                }
                info[list].push_back (std::move (consumer));
            }
        };
        add ("consumer_detail", consumers.names ());
        if (query->directConsumers) {
            add ("direct_consumer_detail", consumers.directNames ());
        }
    }
    target = std::move (info);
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
    json event      = makeEvent ("advisory.v1.stream_action");
    event["stream"] = stream;
    event["action"] = action;
    return event;
}

void JetStream::Impl::sendStreamEvent (Thread& thread,
Tenant& tenant,
const json& event,
const char* subject) {
    const std::string full =
    STREAM_ADVISORY + (subject + ("." + event["stream"].get<std::string> ()));
    if (thread.isWanted (tenant.account, full)) {
        thread.send (tenant.account, full, toText (event));
        thread.flush ();
    }
}

std::unique_ptr<Stream> JetStream::Impl::makeStream (Tenant& tenant,
const StreamConfig& config,
const std::filesystem::path& directory) {
    std::optional<Stream::Files> files;
    if (config.storage == StreamConfig::Storage::File) {
        files = filesIn (directory);
    }
    std::error_code ignored;
    // Maybe with a stream that could not be loaded.
    const bool wasThere = files && std::filesystem::exists (directory, ignored);
    try {
        return std::make_unique<Stream> (
        config, tenant.usageFor (config), spaceFor (config).usage, files);
    } catch (const std::system_error& error) {
        spdlog::error ("can not create a stream: {}", error.what ());
        if (files && !wasThere) {
            // Not later: the next try can use the same directory.
            std::filesystem::remove_all (directory, ignored);
        }
        throw JetStreamError (500, 10049, errorText (error.code ()));
    }
}

void JetStream::Impl::checkMaxStreams (const Tenant& tenant, size_t others) const {
    const auto& max = tenant.limits.maxStreams;
    if (max && others >= static_cast<size_t> (*max)) {
        throw JetStreamError (400, 10027, "maximum number of streams reached");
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
    const auto existing = tenant.find (name);
    checkMaxStreams (tenant, tenant.streams.size () - (existing ? 1 : 0));
    // Clients see the errors in this order. In nats-server, a stream that is
    // there already also needs this room, although nothing more is reserved.
    checkLimits (tenant, config, config.maxBytes, tenant.reserved (config.storage, name));
    validate (config, tenant.limits, _settings.maxDuplicateWindow, tenant.lookup ());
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

    auto stream = makeStream (tenant, config, directoryFor (tenant, config));
    json result = stream->info (true, currentTime ());
    // Did not exist before, like for nats-server also for the same settings.
    result["did_create"] = true;
    const auto host = addStream (tenant, nextThread (), std::move (stream));
    asio::post (host->thread.context, [host] { host->startSources (); });
    sendStreamEvent (tenant, makeStreamEvent (name, "create"), "CREATED");
    return result;
}

json JetStream::Impl::updateStream (const Request& request, std::string_view name, json& event) {
    Tenant& tenant      = *request.tenant;
    StreamConfig config = readStreamConfig (request.body, _settings.strict);
    validate (config, tenant.limits, _settings.maxDuplicateWindow, tenant.lookup ());
    if (config.name != name) {
        throw JetStreamError (400, 10056, "stream name in subject does not match request");
    }
    const auto host = tenant.find (name);
    if (!host) {
        throw JetStreamError::streamNotFound ();
    }
    const StreamConfig old = host->config ();
    if (old.mirror && !config.mirror) {
        // It becomes a normal stream, which can not answer for another one.
        config.mirrorDirect = false;
    }
    // nats-server only checks it when creating a stream.
    requireNoMirrorDirect (config);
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
    host->useConsumers ([&result, &config] (Consumers& consumers, Stream& stream) {
        checkConsumerLimits (consumers, config);
        const Timestamp now = currentTime ();
        stream.configure (config, now);
        consumers.updateRetention ();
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
    host->allowsDirect = config.allowDirect;
    if (!config.mirror) {
        tenant.promote (host);
    }
    asio::post (host->thread.context, [host] {
        host->startTimer ();
        host->startSources ();
    });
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
    const auto trash = temporaryDirectory ();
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
    std::optional<Timestamp> upToTime;
    bool noHeaders = false;
    std::vector<std::string> multiple;
    fields.read ("seq", wanted.sequence);
    fields.read ("last_by_subj", wanted.lastFor);
    fields.read ("next_by_subj", wanted.nextFor);
    fields.read ("start_time", wanted.since);
    fields.read ("no_hdr", noHeaders);
    fields.read ("batch", batch);
    fields.read ("max_bytes", maxBytes);
    // Only for direct requests. Not used here, like in nats-server.
    fields.read ("multi_last", multiple);
    fields.read ("up_to_seq", upToSequence);
    fields.read ("up_to_time", upToTime);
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

void JetStream::Impl::startBackup (Thread& thread, Request request, std::string_view name) {
    if (isEmptyRequest (request.body)) {
        throw JetStreamError::badRequest ();
    }
    if (!request.tenant->find (name)) {
        throw JetStreamError::streamNotFound ();
    }
    const json body = parseRequest (request.body);
    JsonObject fields (body, "JSApiStreamSnapshotRequest");
    std::string subject;
    int64_t chunkSize = 0, window = 0;
    // Every message is always checked.
    bool noConsumers = false, check = false;
    fields.read ("deliver_subject", subject);
    fields.read ("no_consumers", noConsumers);
    fields.read ("chunk_size", chunkSize);
    fields.read ("window_size", window);
    fields.read ("jsck", check);
    fields.finish (_settings.strict);
    if (!isPublishSubject (subject) ||
    subject.find_first_of (" \t\r\n\f") != std::string::npos ||
    isReservedDestination (subject)) {
        throw JetStreamError (400, 10015, "deliver subject not valid");
    }
    constexpr int64_t KB = 1024, MB = 1024 * KB;
    chunkSize = std::clamp (chunkSize == 0 ? 128 * KB : chunkSize, KB, MB);
    window = std::max (std::clamp (window == 0 ? 8 * MB : window, KB, 32 * MB), chunkSize);

    const json client = parseSender (request);
    const auto tenant = request.tenant;
    const auto size   = static_cast<size_t> (chunkSize);
    withStream (thread, std::move (request), name,
    [tenant, client, subject, size, window, noConsumers, maxPause = _settings.maxPause] (
    Consumers& consumers, Stream& stream, const std::shared_ptr<Host>& host) {
        const Timestamp now    = currentTime ();
        const std::string name = stream.config ().name;
        json result            = stream.info (false, now);
        auto saved = noConsumers ? std::vector<SavedConsumer> () : consumers.save ();
        json response{ { "config", std::move (result["config"]) },
            { "state", std::move (result["state"]) } };
        // Starts after the response, and when the stream is free again. It can
        // be changed or deleted by then.
        asio::post (host->thread.context,
        [host, tenant, name, client, subject, size, window, maxPause, state = response["state"],
        backup = StreamBackup (stream, size, now, std::move (saved))] () mutable {
            json event      = makeEvent ("advisory.v1.snapshot_create");
            event["stream"] = name;
            event["state"]  = std::move (state);
            event["client"] = client;
            sendStreamEvent (host->thread, *tenant, event, "SNAPSHOT_CREATE");
            std::make_shared<Backup> (host, tenant,
            Backup::Settings{ name, subject, size, static_cast<size_t> (window) / size, maxPause },
            std::move (backup), client)
            ->start ();
        });
        return response;
    });
}

json JetStream::Impl::startRestore (const Request& request, std::string_view name) {
    if (isEmptyRequest (request.body)) {
        throw JetStreamError::badRequest ();
    }
    const json body = parseRequest (request.body);
    JsonObject fields (body, "JSApiStreamRestoreRequest");
    StreamConfig config;
    if (const auto* value = fields.take ("config")) {
        config = readStreamConfig (value->dump (), _settings.strict);
    }
    // The backup says it again.
    if (const auto* value = fields.take ("state")) {
        JsonObject state (*value, "StreamState");
        for (const char* field : { "messages", "bytes", "first_seq", "first_ts",
             "last_seq", "last_ts", "num_subjects", "subjects", "num_deleted",
             "deleted", "lost", "consumer_count" }) {
            state.take (field);
        }
        state.finish (_settings.strict);
    }
    fields.finish (_settings.strict);
    if (config.name.empty ()) {
        config.name = name;
    }
    if (config.name != name) {
        throw JetStreamError (400, 10056, "stream name in subject does not match request");
    }
    if (name.find_first_of ("\\/") != std::string_view::npos) {
        throw JetStreamError (400, 10128, "Stream name can not contain path separators");
    }
    Tenant& tenant = *request.tenant;
    validate (config, tenant.limits, _settings.maxDuplicateWindow, tenant.lookup ());
    requireNoMirrorDirect (config);
    // Those on their way need space too, and a client can keep them open. There
    // can be several with the same name, as in nats-server: the client may try
    // again after the connection was lost. What they store counts right away,
    // and max_bytes only at the end.
    checkMaxStreams (tenant, tenant.streams.size () + tenant.restores);
    checkLimits (tenant, config, config.maxBytes, tenant.reserved (config.storage));
    requireNoReplicas (config);
    if (tenant.find (name)) {
        throw JetStreamError (400, 10130, "stream name already in use, cannot restore");
    }

    const auto restore = std::make_shared<Restore> (
    *this, nextThread (), request.tenant, config, parseSender (request));
    std::erase_if (_restores, [] (const auto& weak) { return weak.expired (); });
    _restores.push_back (restore);
    tenant.restores++;
    json event      = makeEvent ("advisory.v1.restore_create");
    event["stream"] = name;
    event["client"] = parseSender (request);
    sendStreamEvent (tenant, event, "RESTORE_CREATE");
    restore->start ();
    return { { "deliver_subject", restore->subject } };
}

json JetStream::Impl::finishRestore (Tenant& tenant,
Thread& thread,
std::unique_ptr<Stream>& stream) {
    const StreamConfig& config = stream->config ();
    // Others can have used the time.
    if (tenant.find (config.name)) {
        throw JetStreamError (400, 10130, "stream name already in use, cannot restore");
    }
    checkMaxStreams (tenant, tenant.streams.size ());
    checkLimits (tenant, config, config.maxBytes, tenant.reserved (config.storage));
    if (tenant.overlaps (config)) {
        throw JetStreamError (400, 10065, "subjects overlap with an existing stream");
    }
    if (config.storage == StreamConfig::Storage::File) {
        try {
            stream->placeFiles (directoryFor (tenant, config));
        } catch (const std::system_error& error) {
            throw JetStreamError (
            500, 10062, "restore failed: " + errorText (error.code ()));
        }
    }
    const std::string name = config.name;
    json result            = stream->info (true, currentTime ());
    const auto host        = addStream (tenant, thread, std::move (stream));
    asio::post (thread.context, [host] {
        host->startTimer ();
        host->startSources ();
    });
    sendStreamEvent (tenant, makeStreamEvent (name, "create"), "CREATED");
    return result;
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

void JetStream::describe (Query query, std::function<void (nlohmann::json)> done) {
    _impl->describe (std::move (query), std::move (done));
}

void JetStream::findProblems (HealthQuery query,
std::function<void (std::vector<Problem>)> done) {
    _impl->findProblems (std::move (query), std::move (done));
}

} // namespace stanxx
