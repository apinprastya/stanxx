#include "account.h"
#include <algorithm>
#include <stdexcept>
#include <utility>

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

Traffic Account::traffic () const {
    Traffic result;
    for (const auto& counters : _counters) {
        result += Traffic{ counters.received, counters.sent, counters.lookups,
            counters.cached, counters.cachedReceivers, counters.mostReceivers };
    }
    return result;
}

std::string Account::map (std::string_view subject) const {
    for (const auto& mapping : _settings.mappings) {
        if (isCoveredBy (subject, mapping.source ())) {
            return mapping.apply (subject);
        }
    }
    return std::string (subject);
}

namespace {

[[noreturn]] void fail (const std::string& name, const std::string& reason) {
    throw std::invalid_argument ("account " + name + ": " + reason);
}

std::string localSubject (const ImportSettings& import) {
    return import.localSubject.empty () ? import.subject : import.localSubject;
}

void checkExports (const AccountSettings& account) {
    for (const auto& entry : account.exports) {
        const auto tokens = splitSubject (entry.subject);
        if (!isSubscriptionSubject (entry.subject) ||
        entry.subject.find_first_of (" \t\r\n\f") != std::string::npos) {
            fail (account.name, "\"" + entry.subject + "\" is not a valid subject to export");
        }
        if (entry.accountPosition > tokens.size () ||
        (entry.accountPosition > 0 && tokens[entry.accountPosition - 1] != "*")) {
            fail (account.name,
            "the export of \"" + entry.subject + "\" needs a * at account_token_position");
        }
        if (std::ranges::count_if (account.exports, [&entry] (const ExportSettings& other) {
                return other.subject == entry.subject &&
                other.isService == entry.isService;
            }) > 1) {
            fail (account.name, "exports \"" + entry.subject + "\" twice");
        }
    }
}

// Whether the first one says more exactly which subjects it is for.
bool isMoreSpecific (std::string_view first, std::string_view second) {
    const auto rank = [] (std::string_view token) {
        return token == ">" ? 2 : token == "*" ? 1 : 0;
    };
    return std::ranges::lexicographical_compare (
    splitSubject (first), splitSubject (second), {}, rank, rank);
}

// When there are several, the most specific one decides.
const ExportSettings*
findExport (const AccountSettings& account, std::string_view subject, bool isService) {
    const ExportSettings* result = nullptr;
    for (const auto& entry : account.exports) {
        if (entry.isService == isService && isCoveredBy (subject, entry.subject) &&
        (!result || isMoreSpecific (entry.subject, result->subject))) {
            result = &entry;
        }
    }
    return result;
}

bool mayImport (const std::string& account, const ExportSettings& entry, std::string_view subject) {
    if (entry.accountPosition > 0) {
        return splitSubject (subject)[entry.accountPosition - 1] == account;
    }
    return !entry.accounts || std::ranges::contains (*entry.accounts, account);
}

AccountSettings sortMappings (AccountSettings settings) {
    // nats-server uses a random one when several match.
    std::ranges::stable_sort (settings.mappings, isMoreSpecific, &SubjectMapping::source);
    return settings;
}

} // namespace

Account::Account (AccountSettings settings)
: _settings (sortMappings (std::move (settings))) {
}

Accounts::Accounts (std::vector<AccountSettings> settings, const std::string& system)
: _global ([&settings, this] () -> Account& {
      const auto it = std::ranges::find (settings, GLOBAL, &AccountSettings::name);
      AccountSettings global{ std::string (GLOBAL) };
      if (it != settings.end ()) {
          global = std::move (*it);
          settings.erase (it);
      }
      return _accounts.try_emplace (std::string (GLOBAL), std::move (global))
      .first->second;
  }()) {
    for (auto& account : settings) {
        const std::string name = account.name;
        if (!_accounts.try_emplace (name, std::move (account)).second) {
            throw std::invalid_argument (
            "there are two accounts with the name " + name);
        }
    }
    if (system == GLOBAL) {
        throw std::invalid_argument (
        "$G can not be the system account: every client would see everything");
    }
    if (system == SYSTEM) {
        _accounts.try_emplace (system, AccountSettings{ system });
    }
    _system = find (system);
    if (!_system) {
        throw std::invalid_argument ("there is no account " + system + " for the system");
    }
    if (_system->jetStream ()) {
        fail (system, "the system account can not use jetstream");
    }
    for (const auto& [name, account] : _accounts) {
        checkExports (account._settings);
        for (const auto& entry : account._settings.exports) {
            for (const auto& other : entry.accounts.value_or (std::vector<std::string>{})) {
                if (!_accounts.contains (other)) {
                    fail (name, "exports to " + other + ", but there is no such account");
                }
            }
        }
    }
    for (auto& [name, account] : _accounts) {
        for (const auto& import : account._settings.imports) {
            add (account, import);
        }
    }
    for (const auto& [name, account] : _accounts) {
        for (const auto& import : account._serviceImports) {
            checkServices (import);
        }
    }
}

void Accounts::prepare (size_t shards) {
    for (auto& [name, account] : _accounts) {
        while (account._counters.size () < shards) {
            account._counters.emplace_back ();
        }
    }
}

void Accounts::add (Account& account, const ImportSettings& import) {
    const std::string& name = account.name ();
    const std::string what =
    "the import of \"" + import.subject + "\" from " + import.account + " ";
    const auto source = _accounts.find (import.account);
    if (source == _accounts.end ()) {
        fail (name, what + "is not possible: there is no such account");
    }
    if (&source->second == &account) {
        fail (name, what + "makes no sense in the same account");
    }
    const auto* entry =
    findExport (source->second._settings, import.subject, import.isService);
    if (!entry) {
        fail (name, what + "is not possible: it does not export that");
    }
    if (!mayImport (name, *entry, import.subject)) {
        fail (name, what + "is not allowed: the export is for others");
    }
    if (std::ranges::count_if (account._settings.imports, [&import] (const ImportSettings& other) {
            return other.isService == import.isService &&
            other.account == import.account &&
            (import.isService ? localSubject (other) == localSubject (import) :
                                other.subject == import.subject);
        }) > 1) {
        fail (name, what + "is there twice");
    }

    // The other account can answer one request to any of several subjects.
    const bool isOneService = import.isService &&
    isPublishSubject (import.subject) && !isPublishSubject (localSubject (import));
    std::optional<SubjectRenaming> subjects;
    try {
        subjects.emplace (
        import.subject, isOneService ? import.subject : localSubject (import));
        if (isOneService) {
            const std::string local = localSubject (import);
            if (!isSubscriptionSubject (local) || hasReferences (local)) {
                throw std::invalid_argument ("\"" + local + "\" is not a valid subject here");
            }
            subjects->local = local;
        }
    } catch (const std::invalid_argument& e) {
        fail (name, what + "is not possible: " + e.what ());
    }

    if (!import.isService) {
        account._subscribers.addImport (source->second._subscribers, std::move (*subjects));
        return;
    }
    const auto& added = account._serviceImports.emplace_back (ServiceImport{
    source->second, std::move (*subjects), entry->service, import.share });
    account._services.insert (added.subjects.local, &added);
    // Joins the two groups.
    const Account* const old = source->second._serviceGroup;
    for (auto& [otherName, other] : _accounts) {
        if (other._serviceGroup == old) {
            other._serviceGroup = account._serviceGroup;
        }
    }
}

// Requests must not come back to where they were. Streams need no such check:
// what an account imports never goes on to the next one.
void Accounts::checkServices (const ServiceImport& import) {
    const std::function<void (const ServiceImport&, const std::string&, std::vector<const ServiceImport*>)> check =
    [&] (const ServiceImport& last, const std::string& subject,
    std::vector<const ServiceImport*> seen) {
        seen.push_back (&last);
        for (const auto& next : last.target._serviceImports) {
            const auto common = intersect (subject, next.subjects.local);
            if (!common) {
                continue;
            }
            if (std::ranges::contains (seen, &next)) {
                fail (import.target.name (),
                "requests to \"" + import.subjects.remote + "\" go round in a circle");
            }
            check (next, next.subjects.toRemote.apply (*common), seen);
        }
    };
    check (import, import.subjects.remote, {});
}

Account& Accounts::at (std::string_view name) {
    const auto it = _accounts.find (name);
    if (it == _accounts.end ()) {
        throw std::invalid_argument ("there is no account " + std::string (name));
    }
    return it->second;
}

} // namespace stanxx
