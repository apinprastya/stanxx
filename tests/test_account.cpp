#include "account.h"
#include <gtest/gtest.h>
#include <thread>

using namespace stanxx;

TEST (Accounts, FindsThemByName) {
    Accounts accounts{ { { "A", { .maxPayload = 5 } }, { "B" } } };
    EXPECT_EQ (accounts.at ("A").name (), "A");
    EXPECT_EQ (accounts.at ("A").limits ().maxPayload, 5u);
    EXPECT_FALSE (accounts.at ("B").limits ().maxPayload);
    EXPECT_EQ (&accounts.at ("$G"), &accounts.global ());
    EXPECT_THROW (accounts.at ("a"), std::invalid_argument);
    EXPECT_THROW (Accounts ({ { "A" }, { "A" } }), std::invalid_argument);
    EXPECT_THROW (Accounts ({ { "$G" }, { "$G" } }), std::invalid_argument);
}

TEST (Account, LimitsConnections) {
    Account account{ { "A", { .maxConnections = 2 } } };
    EXPECT_TRUE (account.addConnection ());
    EXPECT_TRUE (account.addConnection ());
    EXPECT_FALSE (account.addConnection ());
    account.removeConnection ();
    EXPECT_TRUE (account.addConnection ());
    EXPECT_EQ (account.connectionCount (), 2u);
    EXPECT_FALSE (Account ({ "A", { .maxConnections = 0 } }).addConnection ());
}

TEST (Account, LimitHoldsWhenManyThreadsConnect) {
    Account account{ { "A", { .maxConnections = 1000 } } };
    std::atomic<int> accepted{};
    {
        std::vector<std::jthread> threads;
        for (int i = 0; i < 4; i++) {
            threads.emplace_back ([&] {
                for (int j = 0; j < 500; j++) {
                    accepted += account.addConnection ();
                }
            });
        }
    }
    EXPECT_EQ (accepted, 1000);
}

namespace {

ExportSettings stream (const std::string& subject) {
    return { .subject = subject };
}
ExportSettings service (const std::string& subject) {
    return { .subject = subject, .isService = true };
}
ImportSettings from (const std::string& account,
const std::string& subject,
const std::string& local = "") {
    return { .account = account, .subject = subject, .localSubject = local };
}
ImportSettings ask (const std::string& account,
const std::string& subject,
const std::string& local = "") {
    return { .account = account, .subject = subject, .localSubject = local, .isService = true };
}

struct TestAccount {
    std::string name;
    std::vector<ExportSettings> exports{};
    std::vector<ImportSettings> imports{};
};
// Nothing when everything is fine.
std::string errorOf (const std::vector<TestAccount>& accounts) {
    std::vector<AccountSettings> settings;
    for (const auto& [name, exports, imports] : accounts) {
        settings.push_back ({ .name = name, .exports = exports, .imports = imports });
    }
    try {
        Accounts{ std::move (settings) };
        return "";
    } catch (const std::invalid_argument& e) {
        return e.what ();
    }
}
bool isRefused (const std::vector<ExportSettings>& exports,
const std::vector<ImportSettings>& imports) {
    return !errorOf ({ { "A", exports }, { "B", {}, imports }, { "C" } }).empty ();
}

} // namespace

TEST (Accounts, OnlyImportWhatIsExported) {
    EXPECT_FALSE (isRefused ({ stream ("a.>") },
    { from ("A", "a.>"), from ("A", "a.b"), from ("A", "a.*") }));
    EXPECT_FALSE (
    isRefused ({ stream ("a"), service ("b") }, { from ("A", "a"), ask ("A", "b") }));
    EXPECT_TRUE (isRefused ({ stream ("a.*") }, { from ("A", "a.>") }));
    EXPECT_TRUE (isRefused ({ stream ("a") }, { from ("A", "b") }));
    EXPECT_TRUE (isRefused ({ stream ("a") }, { ask ("A", "a") }));
    EXPECT_TRUE (isRefused ({ service ("a") }, { from ("A", "a") }));
    EXPECT_TRUE (isRefused ({ stream ("a") }, { from ("X", "a") }));
    EXPECT_TRUE (isRefused ({ stream ("a") }, { from ("$G", "a") }));
    EXPECT_NE (errorOf ({ { "A", { stream ("a") }, { from ("A", "a") } } }), "");
}

TEST (Accounts, ExportsCanBeForSomeAccounts) {
    ExportSettings forB = stream ("a.>"), forC = stream ("a.>"), byName = stream ("*.x");
    forB.accounts          = { "B" };
    forC.accounts          = { "C" };
    byName.accountPosition = 1;
    EXPECT_FALSE (isRefused ({ forB }, { from ("A", "a.b") }));
    EXPECT_TRUE (isRefused ({ forC }, { from ("A", "a.b") }));
    // The more specific one decides.
    EXPECT_TRUE (isRefused ({ stream (">"), forC }, { from ("A", "a.b") }));
    EXPECT_FALSE (isRefused ({ stream ("a.b"), forC }, { from ("A", "a.b") }));
    EXPECT_FALSE (isRefused ({ byName }, { from ("A", "B.x") }));
    EXPECT_TRUE (isRefused ({ byName }, { from ("A", "C.x") }));
    EXPECT_TRUE (isRefused ({ byName }, { from ("A", "*.x") }));
}

TEST (Accounts, RefuseTheSameImportTwice) {
    const std::vector<ExportSettings> all{ stream (">"), service (">") };
    EXPECT_TRUE (isRefused (all, { from ("A", "a"), from ("A", "a", "b") }));
    EXPECT_FALSE (isRefused (all, { from ("A", "a", "x"), from ("A", "b", "x") }));
    EXPECT_TRUE (isRefused (all, { ask ("A", "a", "x"), ask ("A", "b", "x") }));
    EXPECT_FALSE (isRefused (
    all, { ask ("A", "a", "x"), ask ("A", "a", "y"), from ("A", "a", "x") }));
}

TEST (Accounts, RefuseNamesThatCanNotWork) {
    const std::vector<ExportSettings> all{ stream (">"), service (">") };
    EXPECT_TRUE (isRefused (all, { from ("A", "a.*", "b") }));
    EXPECT_TRUE (isRefused (all, { from ("A", "a", "b.*") }));
    EXPECT_TRUE (isRefused (all, { from ("A", "a.*", "b.$1.$1") }));
    EXPECT_TRUE (isRefused (all, { ask ("A", "a.*", "b") }));
    // One request can have many names.
    EXPECT_FALSE (isRefused (all, { ask ("A", "a", "b.*"), ask ("A", "a", "c.>") }));
    EXPECT_TRUE (isRefused (all, { ask ("A", "a", "b..*") }));
    EXPECT_TRUE (isRefused (all, { ask ("A", "a", "b.$1.*") }));
}

TEST (Accounts, RefuseCircles) {
    const auto two = [] (const ImportSettings& a, const ImportSettings& b) {
        const std::vector<ExportSettings> all{ stream (">"), service (">") };
        return errorOf ({ { "A", all, { a } }, { "B", all, { b } } });
    };
    EXPECT_TRUE (two (ask ("B", "x"), ask ("A", "x")).contains ("circle"));
    EXPECT_TRUE (two (ask ("B", "x", "y"), ask ("A", "y", "x")).contains ("circle"));
    EXPECT_EQ (two (ask ("B", "x"), ask ("A", "y")), "");
    // This one ends in A.
    EXPECT_EQ (two (ask ("B", "x"), ask ("A", "y", "x")), "");
    EXPECT_EQ (two (from ("B", "x"), from ("A", "x")), "");
    const std::vector<ExportSettings> all{ stream (">"), service (">") };
    EXPECT_TRUE (
    errorOf ({ { "A", all, { ask ("B", "x.>") } },
             { "B", all, { ask ("C", "x.*") } }, { "C", all, { ask ("A", "x.y") } } })
    .contains ("circle"));
}

TEST (Accounts, GroupThoseThatShareServices) {
    Accounts accounts{ { { .name = "A", .exports = { stream (">"), service (">") } },
    { .name = "B", .imports = { ask ("A", "x") } },
    { .name = "C", .imports = { from ("A", "x") } },
    { .name = "D", .exports = { service ("y") } },
    { .name = "E", .imports = { ask ("D", "y"), ask ("A", "x") } } } };
    const Account* const group = accounts.at ("A").serviceGroup ();
    EXPECT_EQ (accounts.at ("B").serviceGroup (), group);
    EXPECT_EQ (accounts.at ("D").serviceGroup (), group);
    EXPECT_EQ (accounts.at ("E").serviceGroup (), group);
    EXPECT_NE (accounts.at ("C").serviceGroup (), group);
}

TEST (Account, UsesTheMostSpecificMapping) {
    const Account account{ { .name = "A",
    .mappings = { { ">", { { "all.>" } } }, { "a.*", { { "star" } } },
    { "a.b", { { "exact" } } }, { "a.>", { { "rest.>" } } } } } };
    EXPECT_TRUE (account.hasMappings ());
    EXPECT_EQ (account.map ("a.b"), "exact");
    EXPECT_EQ (account.map ("a.x"), "star");
    EXPECT_EQ (account.map ("a.x.y"), "rest.x.y");
    EXPECT_EQ (account.map ("b"), "all.b");
    EXPECT_FALSE (Account ({ .name = "B" }).hasMappings ());
}
