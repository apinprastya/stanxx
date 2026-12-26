#pragma once

#include "subscriber.h"
#include <atomic>
#include <cstddef>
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

struct AccountSettings {
    std::string name;
    AccountLimits limits{};
};

// Clients only see the messages of others in the same account. Can be used from
// any thread.
class Account {
    public:
    explicit Account (AccountSettings settings)
    : _settings (std::move (settings)) {
    }

    const std::string& name () const {
        return _settings.name;
    }
    const AccountLimits& limits () const {
        return _settings.limits;
    }
    SubscriberManager& subscribers () {
        return _subscribers;
    }

    // Returns false when the account is full. Otherwise removeConnection ()
    // must follow at some time.
    bool addConnection ();
    void removeConnection ();
    size_t connectionCount () const {
        return _connections;
    }

    private:
    const AccountSettings _settings;
    SubscriberManager _subscribers;
    std::atomic<size_t> _connections{};
};

// All accounts of a server. They never change, so any thread can use this.
class Accounts {
    public:
    // The account of everybody without another one.
    static constexpr std::string_view GLOBAL = "$G";

    // Adds the global account. Throws when a name is not unique.
    explicit Accounts (std::vector<AccountSettings> settings = {});

    Account& global () {
        return _global;
    }
    // Throws when there is no such account.
    Account& at (std::string_view name);

    private:
    std::map<std::string, Account, std::less<>> _accounts;
    Account& _global;
};

} // namespace stanxx
