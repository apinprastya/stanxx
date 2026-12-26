#include "account.h"
#include <stdexcept>

namespace stanxx {

bool Account::addConnection () {
    const size_t limit = _settings.limits.maxConnections.value_or (SIZE_MAX);
    size_t count       = _connections;
    do {
        if (count >= limit) {
            return false;
        }
    } while (!_connections.compare_exchange_weak (count, count + 1));
    return true;
}

void Account::removeConnection () {
    _connections--;
}

Accounts::Accounts (std::vector<AccountSettings> settings)
: _global (_accounts
           .try_emplace (std::string (GLOBAL), AccountSettings{ std::string (GLOBAL) })
           .first->second) {
    for (auto& account : settings) {
        const std::string name = account.name;
        if (!_accounts.try_emplace (name, std::move (account)).second) {
            throw std::invalid_argument (
            "there are two accounts with the name " + name);
        }
    }
}

Account& Accounts::at (std::string_view name) {
    const auto it = _accounts.find (name);
    if (it == _accounts.end ()) {
        throw std::invalid_argument ("there is no account " + std::string (name));
    }
    return it->second;
}

} // namespace stanxx
