#pragma once

#include "service_replies.h"
#include "stream_config.h"
#include "subject_transform.h"
#include "subscriber.h"
#include "traffic.h"
#include <atomic>
#include <cstddef>
#include <deque>
#include <functional>
#include <map>
#include <optional>
#include <string>
#include <string_view>
#include <vector>

namespace stanxx {

// Nothing means no limit, or the one of the server.
struct AccountLimits {
    std::optional<size_t> maxConnections{};
    // Per client.
    std::optional<size_t> maxSubscriptions{};
    std::optional<size_t> maxPayload{};
};

// What other accounts may import.
struct ExportSettings {
    std::string subject;
    // Requests from others. Otherwise messages for them.
    bool isService{};
    // Nothing means every account.
    std::optional<std::vector<std::string>> accounts{};
    // Not 0: an account may only import subjects with its own name as this
    // token.
    size_t accountPosition{};
    ServiceExport service{};
};

struct ImportSettings {
    std::string account;
    std::string subject;
    // What this account calls it. Empty means the same.
    std::string localSubject{};
    bool isService{};
    // Requests tell the other account more about the client.
    bool share{};
};

struct AccountSettings {
    std::string name;
    AccountLimits limits{};
    std::vector<ExportSettings> exports{};
    std::vector<ImportSettings> imports{};
    std::vector<SubjectMapping> mappings{};
    // Nothing means that it has no streams.
    std::optional<JetStreamLimits> jetStream{};
};

class Account;

// Requests that go to another account.
struct ServiceImport {
    // The account that answers.
    Account& target;
    SubjectRenaming subjects;
    const ServiceExport& service;
    bool share;
};

// Clients only see the messages of others in the same account, and what that
// imports. Can be used from any thread.
class Account {
    public:
    explicit Account (AccountSettings settings);

    const std::string& name () const {
        return _settings.name;
    }
    const AccountLimits& limits () const {
        return _settings.limits;
    }
    const std::optional<JetStreamLimits>& jetStream () const {
        return _settings.jetStream;
    }
    SubscriberManager& subscribers () {
        return _subscribers;
    }
    // For requests from other accounts.
    ServiceReplies& replies () {
        return _replies;
    }

    // The subject that a message really goes to.
    bool hasMappings () const {
        return !_settings.mappings.empty ();
    }
    std::string map (std::string_view subject) const;

    // Calls visit (import) for each service that gets messages to this subject.
    template <typename Visitor>
    void matchServices (std::string_view subject, Visitor&& visit) const {
        _services.match (subject, visit);
    }
    // The same for all accounts between which requests or answers can go.
    const Account* serviceGroup () const {
        return _serviceGroup;
    }

    // Returns false when the account is full. Otherwise removeConnection ()
    // must follow at some time.
    bool addConnection ();
    void removeConnection ();
    size_t connectionCount () const {
        return _connections;
    }

    // Each shard has its own.
    ShardCounters& counters (size_t shard) {
        return _counters[shard];
    }
    Traffic traffic () const;
    // Connections that were closed because they did not read fast enough.
    std::atomic<uint64_t> slowConsumers{};

    const std::vector<ExportSettings>& exports () const {
        return _settings.exports;
    }
    const std::vector<ImportSettings>& imports () const {
        return _settings.imports;
    }
    const std::vector<SubjectMapping>& mappings () const {
        return _settings.mappings;
    }

    private:
    friend class Accounts;

    const AccountSettings _settings;
    SubscriberManager _subscribers;
    ServiceReplies _replies;
    // These do not change once all accounts are there.
    std::deque<ServiceImport> _serviceImports;
    SubjectTree<const ServiceImport*> _services;
    const Account* _serviceGroup = this;
    std::atomic<size_t> _connections{};
    // Does not move: others keep references.
    std::deque<ShardCounters> _counters;
};

// All accounts of a server. They never change, so any thread can use this.
class Accounts {
    public:
    // The account of everybody without another one.
    static constexpr std::string_view GLOBAL = "$G";
    // The usual name of the one for those who watch the server.
    static constexpr std::string_view SYSTEM = "$SYS";

    // Adds the global account, when it is not in there, and the system account
    // when it has the usual name. Throws std::invalid_argument when a name is
    // not unique, an import is not possible, or there is no such system account.
    explicit Accounts (std::vector<AccountSettings> settings = {},
    const std::string& system = std::string (SYSTEM));

    Account& global () {
        return _global;
    }
    // Hears about everything that happens in the server.
    Account& system () {
        return *_system;
    }
    // Nobody has configured accounts for clients.
    bool hasOnlyGlobal () const {
        return _accounts.size () == 2;
    }
    // For so many shards. Only before any thread uses the accounts.
    void prepare (size_t shards);
    // Throws when there is no such account.
    Account& at (std::string_view name);
    template <typename Visitor> void visit (Visitor&& visit) {
        for (auto& [name, account] : _accounts) {
            visit (account);
        }
    }
    // Null when there is no such account.
    Account* find (std::string_view name) {
        const auto it = _accounts.find (name);
        return it == _accounts.end () ? nullptr : &it->second;
    }

    private:
    std::map<std::string, Account, std::less<>> _accounts;
    Account& _global;
    Account* _system{};

    void add (Account& account, const ImportSettings& import);
    static void checkServices (const ServiceImport& import);
};

} // namespace stanxx
