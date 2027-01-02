#include "source_config.h"
#include "stream_config.h"
#include "subject.h"
#include "subject_set.h"
#include <charconv>
#include <deque>
#include <fmt/format.h>
#include <openssl/sha.h>
#include <ranges>
#include <set>

namespace stanxx {

namespace {

constexpr std::string_view BLANKS = " \t\r\n\f";

bool isFilter (std::string_view subject) {
    return isSubscriptionSubject (subject) &&
    subject.find_first_of (BLANKS) == std::string::npos;
}

const std::string& orEverything (const std::string& subject) {
    static const std::string EVERYTHING = ">";
    return subject.empty () ? EVERYTHING : subject;
}

// The stream as others know it: it can have the same name elsewhere.
std::string uniqueName (const SourceConfig& source) {
    return source.external ? source.name + ":" + hashText (source.external->api) :
                             source.name;
}

[[noreturn]] void fail (int code, const std::string& text) {
    throw JetStreamError (400, code, text);
}

void require (bool condition, int code, const char* text) {
    if (!condition) {
        fail (code, text);
    }
}

// Longer ones could need more stack than there is.
void checkLength (std::string_view subject) {
    if (subject.size () > MAX_SUBJECT) {
        throw JetStreamError::invalidConfig (
        fmt::format ("subject is too long, maximum allowed is {}", MAX_SUBJECT));
    }
}

// The codes and texts for mirrors are not those for sources.
struct Errors {
    std::pair<int, const char*> name, consumer, filterAndTransforms,
    transformSource, transform, overlap, messageSize;
};
constexpr Errors MIRROR{
    { 10142, "mirrored stream name is invalid" },
    { 10213, "stream mirror consumer config is invalid" },
    { 10150,
    "mirror with multiple subject transforms cannot also have a single subject "
    "filter" },
    { 10151, "mirror transform source: " },
    { 10154, "mirror transform: " },
    { 10152, "mirror subject filters can not overlap" },
    { 10030, "stream mirror must have max message size >= source" },
};
constexpr Errors SOURCE{
    { 10141, "sourced stream name is invalid" },
    { 10215, "stream source consumer config is invalid" },
    { 10144,
    "source with multiple subject transforms cannot also have a single subject "
    "filter" },
    { 10145, "source transform source: " },
    { 10146, "source transform: " },
    { 10147, "source filters can not overlap" },
    { 10046, "stream source must have max message size >= target" },
};

void checkConsumer (const SourceConfig& source, const Errors& errors) {
    if (!source.consumer) {
        return;
    }
    const auto& [name, subject] = *source.consumer;
    require (isAssetName (name) && isPublishSubject (subject) &&
    subject.size () <= MAX_SUBJECT && subject.find_first_of (BLANKS) == std::string::npos &&
    source.startSequence == 0 && !source.startTime && source.filter.empty (),
    errors.consumer.first, errors.consumer.second);
}

void checkTransforms (const SourceConfig& source, const Errors& errors) {
    SubjectSet all;
    for (const auto& [from, to, headersOnly] : source.transforms) {
        checkLength (from);
        checkLength (to);
        if (!from.empty () && !isFilter (from)) {
            fail (errors.transformSource.first,
            errors.transformSource.second + ("invalid subject " + from));
        }
        try {
            makeTransform ({ from, to });
        } catch (const std::invalid_argument& error) {
            fail (errors.transform.first,
            errors.transform.second + std::string (error.what ()));
        }
    }
    for (const auto& transform : source.transforms) {
        // A consumer could not have both.
        require (!all.findOverlap (orEverything (transform.source)),
        errors.overlap.first, errors.overlap.second);
        all.add (orEverything (transform.source));
    }
}

void checkMessageSize (const StreamConfig& config, const StreamConfig* origin, const Errors& errors) {
    require (!origin || config.maxMessageSize <= 0 ||
    origin->maxMessageSize <= 0 || config.maxMessageSize >= origin->maxMessageSize,
    errors.messageSize.first, errors.messageSize.second);
}

void checkMirror (StreamConfig& config, const StreamLookup& find) {
    const SourceConfig& mirror = *config.mirror;
    require (config.firstSequence == 0, 10143,
    "stream mirrors can not have first sequence configured");
    require (config.subjects.empty (), 10034, "stream mirrors can not contain subjects");
    require (config.sources.empty (), 10031, "stream mirrors can not also contain other sources");
    require (!config.allowsCounter, 10173, "stream mirrors can not also calculate counters");
    require (!config.allowsAtomic, 10198, "stream mirrors can not also use atomic publishing");
    require (!config.allowsFastBatches, 10209, "stream mirrors can not also use batch publishing");
    require (!config.allowsSchedules, 10186, "stream mirrors can not also schedule messages");
    checkConsumer (mirror, MIRROR);
    require (mirror.filter.empty () || mirror.transforms.empty (),
    MIRROR.filterAndTransforms.first, MIRROR.filterAndTransforms.second);
    if (config.deleteMarkerTtl > 0) {
        // They would use numbers of the origin.
        throw JetStreamError::invalidConfig (
        "subject delete markers forbidden on mirrors");
    }
    checkTransforms (mirror, MIRROR);
    require (isAssetName (mirror.name), MIRROR.name.first, MIRROR.name.second);
    if (!mirror.external) {
        const StreamConfig* const origin = find ? find (mirror.name) : nullptr;
        checkMessageSize (config, origin, MIRROR);
        if (origin) {
            if (config.pedantic && config.mirrorDirect != origin->allowDirect) {
                throw JetStreamError::pedantic (
                "origin stream has direct get set, mirror has it disabled");
            }
            config.mirrorDirect = origin->allowDirect;
        }
    }
    checkLength (mirror.filter);
    if (!mirror.filter.empty () && !isFilter (mirror.filter)) {
        throw JetStreamError (500, 10049,
        fmt::format (
        "subject filter '{}' for the mirror invalid subject", mirror.filter));
    }
}

void checkEachSource (const StreamConfig& config, const StreamLookup& find) {
    std::set<std::string> names, consumers;
    for (const auto& source : config.sources) {
        require (isAssetName (source.name), SOURCE.name.first, SOURCE.name.second);
        require (names.insert (source.indexName ()).second, 10140,
        "duplicate source configuration detected");
        require (source.filter.empty () || source.transforms.empty (),
        SOURCE.filterAndTransforms.first, SOURCE.filterAndTransforms.second);
        checkLength (source.filter);
        if (!source.filter.empty () && !isFilter (source.filter)) {
            fail (SOURCE.transformSource.first,
            SOURCE.transformSource.second + ("invalid subject " + source.filter));
        }
        checkTransforms (source, SOURCE);
        checkConsumer (source, SOURCE);
        require (!source.consumer ||
        consumers.insert (uniqueName (source) + " " + source.consumer->name).second,
        10216, "duplicate stream source consumer detected");
        if (!source.external && find) {
            checkMessageSize (config, find (source.name), SOURCE);
        }
    }
}

// Calls `visit` for the mirror and each source.
template <typename Visitor>
void visitAll (const StreamConfig& config, Visitor&& visit) {
    if (config.mirror) {
        visit (*config.mirror);
    }
    for (const auto& source : config.sources) {
        visit (source);
    }
}

void checkExternal (const StreamConfig& config, const StreamLookup& find) {
    visitAll (config, [&] (const SourceConfig& source) {
        if (!source.external || source.external->deliver.empty ()) {
            return;
        }
        const std::string& prefix = source.external->deliver;
        checkLength (prefix);
        if (!isPublishSubject (prefix) || prefix.find_first_of (BLANKS) != std::string::npos) {
            fail (10024, "stream external delivery prefix " + prefix + " must not contain wildcards");
        }
        visitAll (config, [&] (const SourceConfig& other) {
            const auto* const origin =
            other.external || !find ? nullptr : find (other.name);
            if (!origin) {
                return;
            }
            for (const auto& subject : origin->subjects) {
                if (intersect (subject, prefix + "." + subject)) {
                    fail (10022,
                    "stream external delivery prefix " + prefix +
                    " overlaps with stream subject " + subject);
                }
            }
        });
    });
    visitAll (config, [] (const SourceConfig& source) {
        if (!source.external || source.external->api.empty ()) {
            return;
        }
        const std::string& prefix = source.external->api;
        checkLength (prefix);
        if (!isPublishSubject (prefix) || prefix.find_first_of (BLANKS) != std::string::npos) {
            throw JetStreamError::invalidConfig (fmt::format (
            "stream external api prefix {} must be a valid subject without "
            "wildcards",
            nlohmann::json (prefix).dump ()));
        }
        if (prefix == "$JS.API") {
            fail (10021, "stream external api prefix " + prefix + " must not overlap with $JS.API");
        }
    });
}

// Otherwise messages could go around forever. What was there before has no
// cycle, so a new one must come back to this stream.
void checkCycles (const StreamConfig& config, const StreamLookup& find) {
    std::deque<const StreamConfig*> next{ &config };
    std::set<std::string_view> seen;
    while (!next.empty ()) {
        const StreamConfig& stream = *next.front ();
        next.pop_front ();
        visitAll (stream, [&] (const SourceConfig& source) {
            if (source.external) {
                return;
            }
            if (source.name != config.name) {
                const auto* const origin = find ? find (source.name) : nullptr;
                if (origin && seen.insert (origin->name).second) {
                    next.push_back (origin);
                }
            } else if (stream.mirror || source.filter.empty () ||
            std::ranges::any_of (stream.subjects, [&source] (const std::string& subject) {
                return intersect (subject, source.filter).has_value ();
            })) {
                throw JetStreamError::invalidConfig ("detected cycle");
            }
        });
    }
}

} // namespace

std::optional<SubjectTransform> makeTransform (const Renaming& renaming) {
    if (renaming.destination.empty ()) {
        return std::nullopt;
    }
    return SubjectTransform (orEverything (renaming.source), renaming.destination);
}

std::string hashText (std::string_view text) {
    unsigned char digest[SHA256_DIGEST_LENGTH];
    SHA256 (reinterpret_cast<const unsigned char*> (text.data ()), text.size (), digest);
    std::string result;
    for (size_t i = 0; i < 8; i++) {
        result +=
        "0123456789ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz"[digest[i] % 62];
    }
    return result;
}

std::string SourceConfig::indexName () const {
    std::string result = uniqueName (*this);
    if (consumer) {
        result += ":C=" + hashText (consumer->name);
    }
    if (transforms.empty ()) {
        return result + " " + orEverything (filter) + " >";
    }
    std::string from, to;
    for (const auto& transform : transforms) {
        const char* separator = from.empty () ? "" : "\f";
        from += separator + orEverything (transform.source);
        to += separator + orEverything (transform.destination);
    }
    return result + " " + from + " " + to;
}

std::vector<std::string> SourceConfig::filters () const {
    std::vector<std::string> result;
    if (!filter.empty ()) {
        result.push_back (filter);
    }
    for (const auto& transform : transforms) {
        if (orEverything (transform.source) != ">") {
            result.push_back (transform.source);
        }
    }
    return result;
}

SourceConfig readSource (const nlohmann::json& json, bool strict) {
    JsonObject fields (json, "StreamSource");
    SourceConfig result;
    fields.read ("name", result.name);
    fields.read ("opt_start_seq", result.startSequence);
    fields.read ("opt_start_time", result.startTime);
    fields.read ("filter_subject", result.filter);
    if (const auto* transforms = fields.take ("subject_transforms")) {
        if (!transforms->is_array ()) {
            throw JetStreamError::invalidJson (
            "can not unmarshal the value of subject_transforms");
        }
        for (const auto& transform : *transforms) {
            JsonObject inner (transform, "SubjectTransformConfig");
            auto& added = result.transforms.emplace_back ();
            inner.read ("src", added.source);
            inner.read ("dest", added.destination);
            inner.finish (strict);
        }
    }
    if (const auto* external = fields.take ("external")) {
        JsonObject inner (*external, "ExternalStream");
        auto& added = result.external.emplace ();
        inner.read ("api", added.api);
        inner.read ("deliver", added.deliver);
        inner.finish (strict);
    }
    if (const auto* consumer = fields.take ("consumer")) {
        JsonObject inner (*consumer, "StreamConsumerSource");
        auto& added = result.consumer.emplace ();
        inner.read ("name", added.name);
        inner.read ("deliver_subject", added.deliverSubject);
        inner.finish (strict);
    }
    fields.finish (strict);
    return result;
}

nlohmann::json toJson (const SourceConfig& source) {
    nlohmann::json j{ { "name", source.name } };
    if (source.startSequence > 0) {
        j["opt_start_seq"] = source.startSequence;
    }
    if (source.startTime) {
        j["opt_start_time"] = formatTime (*source.startTime);
    }
    if (!source.filter.empty ()) {
        j["filter_subject"] = source.filter;
    }
    for (const auto& transform : source.transforms) {
        j["subject_transforms"].push_back (
        { { "src", transform.source }, { "dest", transform.destination } });
    }
    if (const auto& external = source.external) {
        j["external"] = { { "api", external->api }, { "deliver", external->deliver } };
    }
    if (const auto& consumer = source.consumer) {
        j["consumer"] = { { "name", consumer->name },
            { "deliver_subject", consumer->deliverSubject } };
    }
    return j;
}

nlohmann::json
describeSource (const SourceConfig& source, const SourceStatus& status, uint64_t sequence) {
    const nlohmann::json config = toJson (source);
    nlohmann::json j{ { "name", source.name }, { "lag", status.lag },
        { "active", status.active.value_or (-1) } };
    for (const char* field : { "external", "filter_subject", "subject_transforms" }) {
        if (config.contains (field)) {
            j[field] = config[field];
        }
    }
    if (sequence > 0 && !status.isRecreated) {
        j["seq"] = sequence;
    }
    if (!status.error.is_null ()) {
        j["error"] = status.error;
    }
    return j;
}

void checkSources (StreamConfig& config, const StreamLookup& find) {
    if (!config.mirror && config.sources.empty ()) {
        return;
    }
    if (config.mirror) {
        checkMirror (config, find);
    }
    if (!config.sources.empty () && config.allowsSchedules) {
        throw JetStreamError (400, 10187, "stream source can not also schedule messages");
    }
    checkEachSource (config, find);
    checkExternal (config, find);
    checkCycles (config, find);
}

std::optional<SourceMark> readSourceMark (std::string_view header) {
    const auto readNumber = [] (std::string_view text) {
        uint64_t result{};
        const char* const end    = text.data () + text.size ();
        const auto [stop, error] = std::from_chars (text.data (), end, result);
        return error == std::errc () && stop == end ? result : 0;
    };
    if (header.starts_with ("$JS.ACK.")) {
        // From before nats-server 2.10: the subject for confirmations.
        const auto tokens = splitTokens (header);
        if (tokens.size () != 9 && tokens.size () < 11) {
            return std::nullopt;
        }
        const size_t stream = tokens.size () == 9 ? 2 : 4;
        return SourceMark{ std::string (tokens[stream]), "",
            readNumber (tokens[stream + 3]), "" };
    }
    std::vector<std::string_view> fields;
    for (const auto field : header | std::views::split (' ')) {
        fields.emplace_back (field.begin (), field.end ());
    }
    if (fields.size () == 2) {
        return SourceMark{ std::string (fields[0]), "", readNumber (fields[1]), "" };
    }
    if (fields.size () < 4) {
        return std::nullopt;
    }
    return SourceMark{ std::string (fields[0]),
        fmt::format ("{} {} {}", fields[0], fields[2], fields[3]),
        readNumber (fields[1]), fields.size () > 5 ? std::string (fields[5]) : "" };
}

std::string makeSourceMark (std::string_view indexName,
uint64_t sequence,
std::string_view subject,
std::string_view identity) {
    const size_t name = indexName.find (' ');
    return fmt::format ("{} {}{} {}{}{}", indexName.substr (0, name), sequence,
    indexName.substr (name), subject, identity.empty () ? "" : " ", identity);
}

} // namespace stanxx
