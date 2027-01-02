// Checks for the official C client, see ../run.py.
#include <nats/nats.h>
#include <stdbool.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>

#define WAIT 5000

static natsConnection *nc, *other;

static void must (natsStatus status) {
    if (status != NATS_OK) {
        printf ("failed: %s\n", natsStatus_GetText (status));
        exit (1);
    }
}

static const char* text (natsStatus status) {
    return natsStatus_GetText (status);
}

static void ignoreError (natsConnection* c, natsSubscription* s, natsStatus e, void* closure) {
}

static natsOptions* optionsFor (const char* server) {
    char name[64], url[128];
    snprintf (name, sizeof (name), "NATS_%s", server);
    snprintf (url, sizeof (url), "nats://%s", getenv (name));
    natsOptions* options;
    must (natsOptions_Create (&options));
    must (natsOptions_SetURL (options, url));
    must (natsOptions_SetAllowReconnect (options, false));
    must (natsOptions_SetErrorHandler (options, ignoreError, NULL));
    return options;
}

static natsStatus tryConnect (natsConnection** c, natsOptions* options) {
    const natsStatus status = natsConnection_Connect (c, options);
    natsOptions_Destroy (options);
    return status;
}

// Prints the next messages of a subscription, and destroys it.
static void printMessages (natsSubscription* sub, int count) {
    for (int i = 0; i < count; i++) {
        natsMsg* m;
        must (natsSubscription_NextMsg (&m, sub, WAIT));
        const char* reply = natsMsg_GetReply (m);
        printf (" [%s %s %d %.20s]", natsMsg_GetSubject (m), reply ? reply : "-",
        natsMsg_GetDataLength (m), natsMsg_GetData (m));
        natsMsg_Destroy (m);
    }
    natsSubscription_Destroy (sub);
}

static void answer (natsConnection* c, natsSubscription* s, natsMsg* m, void* closure) {
    must (natsConnection_PublishString (c, natsMsg_GetReply (m), "answer"));
    natsMsg_Destroy (m);
}

static void login (const char* name, const char* server, const char* user, const char* password, const char* token) {
    natsOptions* options = optionsFor (server);
    if (user) {
        must (natsOptions_SetUserInfo (options, user, password));
    }
    if (token) {
        must (natsOptions_SetToken (options, token));
    }
    natsConnection* c = NULL;
    printf ("login with %s: %s\n", name, text (tryConnect (&c, options)));
    natsConnection_Destroy (c);
}

static void loginWithKey (const char* name, const char* key, const char* seedFile) {
    natsOptions* options = optionsFor ("NKEY");
    must (natsOptions_SetNKeyFromSeed (options, getenv (key), getenv (seedFile)));
    natsConnection* c = NULL;
    printf ("login with %s: %s\n", name, text (tryConnect (&c, options)));
    natsConnection_Destroy (c);
}

static volatile bool happened;
static void onEvent (natsConnection* c, void* closure) {
    happened = true;
}
static void tls (const char* name, const char* server, bool withAuthority, bool withCertificate) {
    natsOptions* options = optionsFor (server);
    must (natsOptions_SetSecure (options, true));
    if (withAuthority) {
        must (natsOptions_LoadCATrustedCertificates (options, getenv ("NATS_CA_CERT")));
    }
    if (withCertificate) {
        must (natsOptions_LoadCertificatesChain (
        options, getenv ("NATS_CLIENT_CERT"), getenv ("NATS_CLIENT_KEY")));
    }
    natsConnection* c = NULL;
    natsStatus status = tryConnect (&c, options);
    // Not the text: it depends on how far the client got.
    printf ("%s: connected %d", name, status == NATS_OK);
    if (status == NATS_OK) {
        natsSubscription* sub;
        must (natsConnection_SubscribeSync (&sub, c, "a"));
        must (natsConnection_PublishString (c, "a", "hello"));
        printMessages (sub, 1);
    }
    printf ("\n");
    natsConnection_Destroy (c);
}

static natsConnection* connectTo (const char* server, const char* user, const char* password) {
    natsOptions* options = optionsFor (server);
    must (natsOptions_SetUserInfo (options, user, password));
    natsConnection* c = NULL;
    must (tryConnect (&c, options));
    return c;
}

static natsConnection* connectAs (const char* user, const char* password) {
    return connectTo ("USERS", user, password);
}

// Prints the last error that the client got.
static void printLastError (const char* name, natsConnection* c) {
    must (natsConnection_Flush (c));
    const char* error = NULL;
    const natsStatus status = natsConnection_GetLastError (c, &error);
    printf ("%s: %s %s\n", name, text (status), error ? error : "");
}

// Prints whether the answer has these texts.
static void
askSystem (natsConnection* c, const char* subject, const char* data, const char* const* texts) {
    natsMsg* m = NULL;
    const natsStatus status = natsConnection_RequestString (&m, c, subject, data, WAIT);
    printf ("%s: %s", subject, text (status));
    for (; status == NATS_OK && *texts; texts++) {
        printf (" %d", strstr (natsMsg_GetData (m), *texts) != NULL);
    }
    printf ("\n");
    natsMsg_Destroy (m);
}

static void systemAccount (void) {
    natsConnection* admin = connectTo ("SYSTEM", "admin", "p");
    natsSubscription* sub;
    must (natsConnection_SubscribeSync (&sub, admin, "$SYS.ACCOUNT.A.>"));
    must (natsConnection_Flush (admin));
    natsConnection_Destroy (connectTo ("SYSTEM", "a", "p"));
    printf ("system events:");
    for (int i = 0; i < 4; i++) {
        natsMsg* m;
        must (natsSubscription_NextMsg (&m, sub, WAIT));
        printf (" %s %d", natsMsg_GetSubject (m),
        strstr (natsMsg_GetData (m), "\"user\":\"a\"") != NULL);
        natsMsg_Destroy (m);
    }
    printf ("\n");
    natsSubscription_Destroy (sub);

    natsConnection* a = connectTo ("SYSTEM", "a", "p");
    askSystem (a, "$SYS.REQ.USER.INFO", "",
    (const char*[]){ "\"user\":\"a\"", "\"account\":\"A\"", "\"deny\":[\"private\"]", NULL });
    askSystem (a, "$SYS.REQ.SERVER.PING", "", (const char*[]){ NULL });
    askSystem (admin, "$SYS.REQ.SERVER.PING", "",
    (const char*[]){ "\"name\":\"watched\"", "\"connections\":2", "\"data\"", NULL });
    askSystem (admin, "$SYS.REQ.ACCOUNT.A.CONNZ", "{\"auth\":true}",
    (const char*[]){ "\"authorized_user\":\"a\"", "\"lang\":\"C\"", NULL });
    natsConnection_Destroy (a);
    natsConnection_Destroy (admin);
}

static void accounts (void) {
    const char* users[] = { "a", "a2", "b" };
    natsConnection* clients[3];
    natsSubscription* subs[3];
    for (int i = 0; i < 3; i++) {
        clients[i] = connectTo ("ACCOUNTS", users[i], "p");
        must (natsConnection_SubscribeSync (&subs[i], clients[i], "x"));
        must (natsConnection_Flush (clients[i]));
    }
    for (int i = 0; i < 3; i++) {
        must (natsConnection_PublishString (clients[i], "x", users[i]));
        must (natsConnection_Flush (clients[i]));
    }
    printf ("separate accounts:");
    for (int i = 0; i < 3; i++) {
        printMessages (subs[i], i < 2 ? 2 : 1);
        natsConnection_Destroy (clients[i]);
    }
    printf ("\n");

    natsConnection* small = connectTo ("ACCOUNTS", "small", "p");
    must (natsConnection_Flush (small));
    nats_Sleep (100);
    natsConnection* refused = NULL;
    natsOptions* options    = optionsFor ("ACCOUNTS");
    must (natsOptions_SetUserInfo (options, "small", "p"));
    printf ("refused by a full account: %d\n", tryConnect (&refused, options) != NATS_OK);
    natsConnection_Destroy (refused);
    printf ("payload limit of the account: %d\n", (int) natsConnection_GetMaxPayload (small));
    must (natsConnection_SubscribeSync (&subs[0], small, "x"));
    must (natsConnection_SubscribeSync (&subs[1], small, "y"));
    // This client disconnects after such an error, so it can not flush.
    nats_Sleep (100);
    const char* error = NULL;
    natsConnection_GetLastError (small, &error);
    printf ("subscription limit of the account: %s\n", error ? error : "");
    natsSubscription_Destroy (subs[0]);
    natsSubscription_Destroy (subs[1]);
    natsConnection_Destroy (small);
}

static void respondOnce (natsConnection* c, natsSubscription* sub, natsMsg* m, void* closure) {
    const char *info = NULL, *header = NULL;
    must (natsMsgHeader_Get (m, "Nats-Request-Info", &info));
    natsMsgHeader_Get (m, "A", &header);
    char answer[200];
    // The rest is the round trip time.
    snprintf (answer, sizeof (answer), "%s %.*s %.*s %s",
    natsMsg_GetSubject (m), natsMsg_GetDataLength (m), natsMsg_GetData (m),
    (int)strcspn (info, ","), info, header ? header : "");
    must (natsConnection_PublishString (c, natsMsg_GetReply (m), answer));
    natsMsg_Destroy (m);
}
static void respondOften (natsConnection* c, natsSubscription* sub, natsMsg* m, void* closure) {
    const char* answers[] = { "1", "2", "", "3" };
    for (int i = 0; i < 4; i++) {
        must (natsConnection_PublishString (c, natsMsg_GetReply (m), answers[i]));
    }
    natsMsg_Destroy (m);
}
static void printState (const jsStreamInfo* info) {
    printf (" [%d messages, %d bytes, %d-%d]", (int)info->State.Msgs, (int)info->State.Bytes,
    (int)info->State.FirstSeq, (int)info->State.LastSeq);
}

static void store (jsCtx* js, const char* subject, const char* data, const char* id, const char* stream) {
    jsPubOptions options;
    must (jsPubOptions_Init (&options));
    options.MsgId        = id;
    options.ExpectStream = stream;
    jsPubAck* ack        = NULL;
    jsErrCode code       = 0;
    const natsStatus status =
    js_Publish (&ack, js, subject, data, (int)strlen (data), &options, &code);
    if (status == NATS_OK) {
        printf (" [%s %d %d]", ack->Stream, (int)ack->Sequence, ack->Duplicate);
    } else {
        printf (" [%s, %d]", text (status), code);
    }
    jsPubAck_Destroy (ack);
}

static void streams (void) {
    natsConnection* c = NULL;
    jsCtx* js         = NULL;
    must (tryConnect (&c, optionsFor ("JETSTREAM")));
    must (natsConnection_JetStream (&js, c, NULL));

    const char* subjects[] = { "c.*", "more.c" };
    jsStreamConfig config;
    must (jsStreamConfig_Init (&config));
    config.Name        = "C";
    config.Subjects    = subjects;
    config.SubjectsLen = 1;
    config.Storage     = js_MemoryStorage;
    config.MaxMsgs     = 5;
    jsStreamInfo* info = NULL;
    jsErrCode code     = 0;
    printf ("streams:");
    must (js_AddStream (&info, js, &config, NULL, &code));
    printf (" %s %d %d", info->Config->Subjects[0], (int)info->Config->MaxMsgs, (int)info->Config->Replicas);
    jsStreamInfo_Destroy (info);
    store (js, "c.a", "one", "1", NULL);
    store (js, "c.b", "two", "1", NULL);
    store (js, "c.b", "two", "2", "C");
    store (js, "c.a", "three", NULL, "X");
    store (js, "nobody.stores.this", "x", NULL, NULL);
    for (int i = 0; i < 100; i++) {
        must (js_PublishAsync (js, "c.x", "async", 5, NULL));
    }
    must (js_PublishAsyncComplete (js, NULL));
    must (js_GetStreamInfo (&info, js, "C", NULL, &code));
    printState (info);
    jsStreamInfo_Destroy (info);

    natsMsg* m;
    must (js_GetMsg (&m, js, "C", 99, NULL, &code));
    printf (" %s %.5s", natsMsg_GetSubject (m), natsMsg_GetData (m));
    natsMsg_Destroy (m);
    must (js_GetLastMsg (&m, js, "C", "c.x", NULL, &code));
    printf (" %d", (int)natsMsg_GetSequence (m));
    natsMsg_Destroy (m);
    must (js_DeleteMsg (js, "C", 99, NULL, &code));
    printf (" %s", text (js_GetMsg (&m, js, "C", 99, NULL, &code)));
    printf (" %d", code);

    config.SubjectsLen = 2;
    config.MaxMsgs     = 2;
    must (js_UpdateStream (&info, js, &config, NULL, &code));
    printf (" %s", info->Config->Subjects[1]);
    printState (info);
    jsStreamInfo_Destroy (info);
    config.Storage = js_FileStorage;
    printf (" %s", text (js_UpdateStream (&info, js, &config, NULL, &code)));
    printf (" %d", code);
    must (js_PurgeStream (js, "C", NULL, &code));
    jsAccountInfo* account;
    must (js_GetAccountInfo (&account, js, NULL, &code));
    printf (" %d %d", (int)account->Streams, (int)account->Memory);
    jsAccountInfo_Destroy (account);
    must (js_DeleteStream (js, "C", NULL, &code));
    printf (" %s", text (js_GetStreamInfo (&info, js, "C", NULL, &code)));
    printf (" %d\n", code);

    jsCtx_Destroy (js);
    natsConnection_Destroy (c);
}

static void printEntry (const kvEntry* e) {
    printf (" [%s %.*s %d %d %d]", kvEntry_Key (e), kvEntry_ValueLen (e),
    kvEntry_ValueLen (e) > 0 ? (const char*)kvEntry_Value (e) : "",
    (int)kvEntry_Revision (e), (int)kvEntry_Delta (e), kvEntry_Operation (e));
}

static void getEntry (kvStore* kv, const char* key) {
    kvEntry* e              = NULL;
    const natsStatus status = kvStore_Get (&e, kv, key);
    if (status == NATS_OK) {
        printEntry (e);
        kvEntry_Destroy (e);
    } else {
        printf (" [%s]", text (status));
    }
}

static void history (kvStore* kv, const char* key) {
    kvEntryList list;
    must (kvStore_History (&list, kv, key, NULL));
    for (int i = 0; i < list.Count; i++) {
        printEntry (list.Entries[i]);
    }
    kvEntryList_Destroy (&list);
}

// The object store is missing in the version that CI uses.
static void keyValue (void) {
    natsConnection* c = NULL;
    jsCtx* js         = NULL;
    must (tryConnect (&c, optionsFor ("JETSTREAM")));
    must (natsConnection_JetStream (&js, c, NULL));
    kvConfig config;
    must (kvConfig_Init (&config));
    config.Bucket      = "C";
    config.History     = 2;
    config.StorageType = js_MemoryStorage;
    kvStore* kv        = NULL;
    printf ("key-value bucket:");
    must (js_CreateKeyValue (&kv, js, &config));
    uint64_t revision = 0;
    for (int i = 0; i < 3; i++) {
        must (kvStore_PutString (&revision, kv, "a", "value"));
    }
    must (kvStore_CreateString (&revision, kv, "b.c", "new"));
    printf (" %d", (int)revision);
    printf (" %s", text (kvStore_CreateString (NULL, kv, "b.c", "twice")));
    printf (" %s", text (kvStore_UpdateString (NULL, kv, "a", "x", 1)));
    must (kvStore_UpdateString (&revision, kv, "a", "updated", 3));
    getEntry (kv, "a");
    getEntry (kv, "x");
    must (kvStore_Delete (kv, "b.c"));
    getEntry (kv, "b.c");
    must (kvStore_CreateString (NULL, kv, "b.c", "again"));
    history (kv, "a");
    must (kvStore_Purge (kv, "a", NULL));
    history (kv, "a");
    kvKeysList keys;
    must (kvStore_Keys (&keys, kv, NULL));
    for (int i = 0; i < keys.Count; i++) {
        printf (" %s", keys.Keys[i]);
    }
    kvKeysList_Destroy (&keys);
    kvStatus* status;
    must (kvStore_Status (&status, kv));
    printf (" %d %d", (int)kvStatus_Values (status), (int)kvStatus_History (status));
    kvStatus_Destroy (status);
    kvStore_Destroy (kv);
    must (js_DeleteKeyValue (js, "C"));
    printf (" %s\n", text (js_KeyValue (&kv, js, "C")));
    jsCtx_Destroy (js);
    natsConnection_Destroy (c);
}

static void waitFor (jsCtx* js, const char* stream, uint64_t count) {
    for (bool isThere = false; !isThere; nats_Sleep (10)) {
        jsStreamInfo* info;
        must (js_GetStreamInfo (&info, js, stream, NULL, NULL));
        isThere = info->State.Msgs >= count;
        if (isThere) {
            printf (" %s %d %d", stream, (int)info->State.LastSeq,
            info->Mirror ? info->Config->MirrorDirect : (int)info->SourcesLen);
        }
        jsStreamInfo_Destroy (info);
    }
}

static void mirrors (void) {
    natsConnection* c = NULL;
    jsCtx* js         = NULL;
    must (tryConnect (&c, optionsFor ("JETSTREAM")));
    must (natsConnection_JetStream (&js, c, NULL));
    jsStreamConfig config;
    must (jsStreamConfig_Init (&config));
    const char* subjects[] = { "origin.*" };
    config.Name            = "ORIGIN";
    config.Subjects        = subjects;
    config.SubjectsLen     = 1;
    config.Storage         = js_MemoryStorage;
    jsErrCode code         = 0;
    printf ("mirrors and sources:");
    must (js_AddStream (NULL, js, &config, NULL, &code));
    store (js, "origin.a", "one", NULL, NULL);
    store (js, "origin.b", "two", NULL, NULL);

    jsStreamSource source;
    must (jsStreamSource_Init (&source));
    source.Name        = "ORIGIN";
    config.Name        = "MIRROR";
    config.SubjectsLen = 0;
    config.Mirror      = &source;
    must (js_AddStream (NULL, js, &config, NULL, &code));
    waitFor (js, "MIRROR", 2);

    jsStreamSource* sources[] = { &source };
    source.FilterSubject      = "origin.b";
    config.Name               = "ALL";
    config.Mirror             = NULL;
    config.Sources            = sources;
    config.SourcesLen         = 1;
    must (js_AddStream (NULL, js, &config, NULL, &code));
    waitFor (js, "ALL", 1);
    natsMsg* m;
    must (js_GetMsg (&m, js, "ALL", 1, NULL, &code));
    const char* mark;
    must (natsMsgHeader_Get (m, "Nats-Stream-Source", &mark));
    printf (" %s %.28s", natsMsg_GetSubject (m), mark);
    natsMsg_Destroy (m);
    source.Name = "ALL";
    printf (" %s", text (js_UpdateStream (NULL, js, &config, NULL, &code)));
    printf (" %d\n", (int)code);
    const char* names[] = { "ALL", "MIRROR", "ORIGIN" };
    for (int i = 0; i < 3; i++) {
        must (js_DeleteStream (js, names[i], NULL, &code));
    }
    jsCtx_Destroy (js);
    natsConnection_Destroy (c);
}

static void printConsumed (natsMsg* m) {
    jsMsgMetaData* meta;
    must (natsMsg_GetMetaData (&meta, m));
    printf (" [%s %.*s %d %d %d %d]", natsMsg_GetSubject (m), natsMsg_GetDataLength (m),
    natsMsg_GetData (m), (int)meta->NumDelivered, (int)meta->Sequence.Stream,
    (int)meta->Sequence.Consumer, (int)meta->NumPending);
    jsMsgMetaData_Destroy (meta);
}

static void consumers (void) {
    natsConnection* c = NULL;
    jsCtx* js         = NULL;
    jsErrCode code    = 0;
    must (tryConnect (&c, optionsFor ("JETSTREAM")));
    must (natsConnection_JetStream (&js, c, NULL));
    const char* subject = "cc.*";
    jsStreamConfig config;
    must (jsStreamConfig_Init (&config));
    config.Name        = "CC";
    config.Subjects    = &subject;
    config.SubjectsLen = 1;
    config.Storage     = js_FileStorage;
    must (js_AddStream (NULL, js, &config, NULL, &code));
    for (int i = 0; i < 6; i++) {
        must (js_Publish (NULL, js, i % 2 ? "cc.b" : "cc.a", i % 2 ? "odd" : "even", 4 - i % 2, NULL, &code));
    }

    printf ("consumers:");
    jsConsumerConfig wanted;
    must (jsConsumerConfig_Init (&wanted));
    wanted.Durable       = "D";
    wanted.AckPolicy     = js_AckExplicit;
    wanted.FilterSubject = "cc.a";
    wanted.MaxDeliver    = 3;
    jsConsumerInfo* info;
    must (js_AddConsumer (&info, js, "CC", &wanted, NULL, &code));
    printf (" %s %d %d %d", info->Name, (int)info->Config->MaxDeliver,
    (int)info->Config->MaxAckPending, (int)info->NumPending);
    jsConsumerInfo_Destroy (info);

    natsSubscription* sub;
    jsSubOptions options;
    must (jsSubOptions_Init (&options));
    options.Stream   = "CC";
    options.Consumer = "D";
    must (js_PullSubscribe (&sub, js, "cc.a", "D", NULL, &options, &code));
    natsMsgList list;
    must (natsSubscription_Fetch (&list, sub, 3, WAIT, &code));
    for (int i = 0; i < list.Count; i++) {
        printConsumed (list.Msgs[i]);
    }
    must (natsMsg_AckSync (list.Msgs[0], NULL, &code));
    must (natsMsg_InProgress (list.Msgs[1], NULL));
    must (natsMsg_NakWithDelay (list.Msgs[1], 50, NULL));
    must (natsMsg_Term (list.Msgs[2], NULL));
    natsMsgList_Destroy (&list);
    // nats-server can handle a request before the confirmation that came first.
    nats_Sleep (20);
    must (natsSubscription_Fetch (&list, sub, 1, WAIT, &code));
    printConsumed (list.Msgs[0]);
    must (natsMsg_AckSync (list.Msgs[0], NULL, &code));
    natsMsgList_Destroy (&list);
    printf (" %s", text (natsSubscription_Fetch (&list, sub, 1, 50, &code)));

    must (js_GetConsumerInfo (&info, js, "CC", "D", NULL, &code));
    printf (" %d %d %d %d", (int)info->Delivered.Consumer, (int)info->AckFloor.Stream,
    (int)info->NumAckPending, (int)info->NumPending);
    jsConsumerInfo_Destroy (info);
    wanted.AckPolicy = js_AckAll;
    printf (" %s", text (js_AddConsumer (NULL, js, "CC", &wanted, NULL, &code)));
    printf (" %d", code);
    printf (" %s", text (js_GetConsumerInfo (&info, js, "CC", "nobody", NULL, &code)));
    printf (" %d", code);
    natsSubscription_Destroy (sub);
    must (js_DeleteConsumer (js, "CC", "D", NULL, &code));
    must (js_DeleteStream (js, "CC", NULL, &code));

    must (jsStreamConfig_Init (&config));
    config.Name      = "CQ";
    config.Retention = js_WorkQueuePolicy;
    must (js_AddStream (NULL, js, &config, NULL, &code));
    store (js, "CQ", "one", NULL, NULL);
    store (js, "CQ", "two", NULL, NULL);
    must (js_PullSubscribe (&sub, js, "CQ", "Q", NULL, NULL, &code));
    must (natsSubscription_Fetch (&list, sub, 1, WAIT, &code));
    printConsumed (list.Msgs[0]);
    must (natsMsg_AckSync (list.Msgs[0], NULL, &code));
    natsMsgList_Destroy (&list);
    wanted.Durable       = "R";
    wanted.AckPolicy     = js_AckExplicit;
    wanted.FilterSubject = NULL;
    printf (" %s", text (js_AddConsumer (NULL, js, "CQ", &wanted, NULL, &code)));
    printf (" %d", code);
    jsStreamInfo* stream;
    must (js_GetStreamInfo (&stream, js, "CQ", NULL, &code));
    printState (stream);
    jsStreamInfo_Destroy (stream);
    natsSubscription_Destroy (sub);
    must (js_DeleteStream (js, "CQ", NULL, &code));
    printf ("\n");
    jsCtx_Destroy (js);
    natsConnection_Destroy (c);
}

// This client has no functions to pause or reset consumers, or for groups.
static void streamOfAnotherAccount (void) {
    natsConnection *a = connectTo ("SHARED_STREAMS", "a", "p"),
                   *b = connectTo ("SHARED_STREAMS", "b", "p");
    jsCtx *own = NULL, *js = NULL;
    jsErrCode code = 0;
    jsOptions options;
    must (jsOptions_Init (&options));
    options.Prefix = "FROM.A";
    must (natsConnection_JetStream (&own, a, NULL));
    must (natsConnection_JetStream (&js, b, &options));
    const char* subject = "cb.*";
    jsStreamConfig config;
    must (jsStreamConfig_Init (&config));
    config.Name        = "CB";
    config.Subjects    = &subject;
    config.SubjectsLen = 1;
    config.Storage     = js_MemoryStorage;
    must (js_AddStream (NULL, own, &config, NULL, &code));
    for (int i = 0; i < 4; i++) {
        must (js_Publish (NULL, own, "cb.a", "text", 4, NULL, &code));
    }

    printf ("read a stream of another account:");
    jsConsumerConfig wanted;
    must (jsConsumerConfig_Init (&wanted));
    wanted.Durable   = "D";
    wanted.AckPolicy = js_AckExplicit;
    must (js_AddConsumer (NULL, js, "CB", &wanted, NULL, &code));
    jsSubOptions binding;
    must (jsSubOptions_Init (&binding));
    binding.Stream   = "CB";
    binding.Consumer = "D";
    natsSubscription* sub;
    must (js_PullSubscribe (&sub, js, "cb.*", "D", NULL, &binding, &code));
    natsMsgList list;
    must (natsSubscription_Fetch (&list, sub, 3, WAIT, &code));
    for (int i = 0; i < list.Count; i++) {
        printConsumed (list.Msgs[i]);
        must (natsMsg_AckSync (list.Msgs[i], NULL, &code));
    }
    natsMsgList_Destroy (&list);
    jsConsumerInfo* info;
    must (js_GetConsumerInfo (&info, js, "CB", "D", NULL, &code));
    printf (" %d %d\n", (int)info->AckFloor.Stream, (int)info->NumPending);
    jsConsumerInfo_Destroy (info);
    natsSubscription_Destroy (sub);
    must (js_DeleteStream (own, "CB", NULL, &code));
    jsCtx_Destroy (own);
    jsCtx_Destroy (js);
    natsConnection_Destroy (a);
    natsConnection_Destroy (b);
}

static void pushConsumers (void) {
    natsConnection* c = NULL;
    jsCtx* js         = NULL;
    jsErrCode code    = 0;
    must (tryConnect (&c, optionsFor ("JETSTREAM")));
    must (natsConnection_JetStream (&js, c, NULL));
    const char* subject = "cp.*";
    jsStreamConfig config;
    must (jsStreamConfig_Init (&config));
    config.Name        = "CP";
    config.Subjects    = &subject;
    config.SubjectsLen = 1;
    must (js_AddStream (NULL, js, &config, NULL, &code));
    for (int i = 0; i < 4; i++) {
        must (js_Publish (NULL, js, i % 2 ? "cp.b" : "cp.a", "text", 4, NULL, &code));
    }

    printf ("push consumers:");
    natsSubscription* sub;
    natsSubscription* second;
    natsMsg* m;
    jsSubOptions options;
    must (jsSubOptions_Init (&options));
    options.Config.Durable   = "P";
    options.Config.AckPolicy = js_AckExplicit;
    options.ManualAck        = true;
    must (js_SubscribeSync (&sub, js, "cp.a", NULL, &options, &code));
    for (int i = 0; i < 2; i++) {
        must (natsSubscription_NextMsg (&m, sub, WAIT));
        printConsumed (m);
        must (natsMsg_AckSync (m, NULL, &code));
        natsMsg_Destroy (m);
    }
    jsConsumerInfo* info;
    must (js_GetConsumerInfo (&info, js, "CP", "P", NULL, &code));
    printf (" %d %d", info->PushBound, (int)info->AckFloor.Stream);
    jsConsumerInfo_Destroy (info);
    natsSubscription_Destroy (sub);

    // One of the two gets it.
    must (jsSubOptions_Init (&options));
    options.Queue = "group";
    must (js_SubscribeSync (&sub, js, "cp.b", NULL, &options, &code));
    must (js_SubscribeSync (&second, js, "cp.b", NULL, &options, &code));
    int count = 0;
    for (int i = 0; i < 40 && count < 2; i++) {
        if (natsSubscription_NextMsg (&m, i % 2 ? sub : second, 20) == NATS_OK) {
            count++;
            natsMsg_Destroy (m);
        }
    }
    printf (" %d", count);
    natsSubscription_Destroy (sub);
    natsSubscription_Destroy (second);

    must (jsSubOptions_Init (&options));
    options.Ordered = true;
    must (js_SubscribeSync (&sub, js, "cp.*", NULL, &options, &code));
    for (int i = 0; i < 4; i++) {
        must (natsSubscription_NextMsg (&m, sub, WAIT));
        printConsumed (m);
        natsMsg_Destroy (m);
    }
    natsSubscription_Destroy (sub);

    // What watchers of keys do.
    options.Config.DeliverPolicy = js_DeliverLastPerSubject;
    must (js_SubscribeSync (&sub, js, "cp.*", NULL, &options, &code));
    must (js_Publish (NULL, js, "cp.c", "new", 3, NULL, &code));
    for (int i = 0; i < 3; i++) {
        must (natsSubscription_NextMsg (&m, sub, WAIT));
        natsMsg_Destroy (m);
    }
    printf (" %d", (int)natsSubscription_NextMsg (&m, sub, 20));
    natsSubscription_Destroy (sub);
    must (js_DeleteStream (js, "CP", NULL, &code));
    printf ("\n");
    jsCtx_Destroy (js);
    natsConnection_Destroy (c);
}

static void direct (void) {
    natsConnection* c = NULL;
    jsCtx* js         = NULL;
    must (tryConnect (&c, optionsFor ("JETSTREAM")));
    must (natsConnection_JetStream (&js, c, NULL));
    natsSubscription* copies = NULL;
    must (natsConnection_SubscribeSync (&copies, c, "copy.*"));

    const char* subjects[] = { "cd.*" };
    jsRePublish republish;
    must (jsRePublish_Init (&republish));
    republish.Source      = "direct.*";
    republish.Destination = "copy.$1";
    jsStreamConfig config;
    must (jsStreamConfig_Init (&config));
    config.Name                         = "CD";
    config.Subjects                     = subjects;
    config.SubjectsLen                  = 1;
    config.Storage                      = js_MemoryStorage;
    config.AllowDirect                  = true;
    config.SubjectTransform.Source      = "cd.*";
    config.SubjectTransform.Destination = "direct.$1";
    config.RePublish                    = &republish;
    jsStreamInfo* info                  = NULL;
    printf ("read directly:");
    must (js_AddStream (&info, js, &config, NULL, NULL));
    printf (" %d %s %s", info->Config->AllowDirect, info->Config->SubjectTransform.Destination,
    info->Config->RePublish->Destination);
    jsStreamInfo_Destroy (info);
    store (js, "cd.a", "one", NULL, NULL);
    store (js, "cd.b", "two", NULL, NULL);
    store (js, "cd.a", "three", NULL, NULL);
    natsMsg* m;
    for (int i = 0; i < 3; i++) {
        const char* last = NULL;
        must (natsSubscription_NextMsg (&m, copies, 5000));
        must (natsMsgHeader_Get (m, "Nats-Last-Sequence", &last));
        printf (" %s %s %s", natsMsg_GetSubject (m), natsMsg_GetData (m), last);
        natsMsg_Destroy (m);
    }
    // By number, the last of a subject, the next of a subject, and none.
    for (int i = 0; i < 4; i++) {
        jsDirectGetMsgOptions options;
        must (jsDirectGetMsgOptions_Init (&options));
        options.Sequence      = i == 0 ? 2 : i == 3 ? 99 : 0;
        options.LastBySubject = i == 1 ? "direct.a" : NULL;
        options.NextBySubject = i == 2 ? "direct.b" : NULL;
        const natsStatus status = js_DirectGetMsg (&m, js, "CD", NULL, &options);
        if (status == NATS_OK) {
            printf (" [%s %d %s]", natsMsg_GetSubject (m), (int)natsMsg_GetSequence (m), natsMsg_GetData (m));
            natsMsg_Destroy (m);
        } else {
            printf (" [%s]", text (status));
        }
    }
    printf ("\n");
    must (js_DeleteStream (js, "CD", NULL, NULL));
    natsSubscription_Destroy (copies);
    jsCtx_Destroy (js);
    natsConnection_Destroy (c);
}

static void sharing (void) {
    natsConnection *a = connectTo ("SHARING", "a", "p"),
                   *b = connectTo ("SHARING", "b", "p");
    natsSubscription *news, *inbox, *help, *many;
    must (natsConnection_SubscribeSync (&news, b, "a.news.*"));
    must (natsConnection_SubscribeSync (&inbox, b, "answers"));
    must (natsConnection_Flush (b));
    must (natsConnection_PublishString (a, "news.x", "hello"));
    printf ("sharing between accounts:");
    printMessages (news, 1);
    natsMsg* answer = NULL;
    printf (" nobody: %s",
    text (natsConnection_RequestString (&answer, b, "ask.x", "", 5000)));
    must (natsConnection_QueueSubscribe (&help, a, "help.*", "q", respondOnce, NULL));
    must (natsConnection_Subscribe (&many, a, "many", respondOften, NULL));
    must (natsConnection_Flush (a));
    natsMsg* request = NULL;
    must (natsMsg_Create (&request, "ask.x", NULL, "one", 3));
    must (natsMsgHeader_Set (request, "A", "b"));
    must (natsConnection_RequestMsg (&answer, b, request, 5000));
    printf (" %.*s,", natsMsg_GetDataLength (answer), natsMsg_GetData (answer));
    natsMsg_Destroy (request);
    natsMsg_Destroy (answer);
    must (natsConnection_RequestString (&answer, b, "old", "two", 5000));
    printf (" %.*s", natsMsg_GetDataLength (answer), natsMsg_GetData (answer));
    natsMsg_Destroy (answer);
    must (natsConnection_PublishRequestString (b, "many", "answers", ""));
    printMessages (inbox, 3);
    printf ("\n");
    natsSubscription_Destroy (help);
    natsSubscription_Destroy (many);
    natsConnection_Destroy (a);
    natsConnection_Destroy (b);
}

static void permissions (void) {
    natsSubscription *sub, *refused;
    natsConnection* app     = connectAs ("app", "a");
    natsConnection* admin   = connectAs ("admin", "s3cret");
    natsConnection* service = connectAs ("service", "s");

    must (natsConnection_PublishString (app, "app.a", ""));
    printLastError ("allowed to publish", app);
    must (natsConnection_PublishString (app, "other", ""));
    printLastError ("not allowed to publish", app);
    must (natsConnection_SubscribeSync (&refused, app, "app.>"));
    printLastError ("not allowed to subscribe", app);
    natsSubscription_Destroy (refused);
    must (natsConnection_QueueSubscribeSync (&refused, app, "work", "others"));
    printLastError ("not allowed queue group", app);
    natsSubscription_Destroy (refused);

    must (natsConnection_SubscribeSync (&sub, app, "app.*"));
    must (natsConnection_Flush (app));
    must (natsConnection_PublishString (admin, "app.secret", ""));
    must (natsConnection_PublishString (admin, "app.a", ""));
    printf ("denied subjects in a wildcard:");
    printMessages (sub, 1);

    must (natsConnection_Subscribe (&sub, service, "service", answer, NULL));
    must (natsConnection_Flush (service));
    printf ("\nallowed responses:");
    for (int i = 0; i < 3; i++) {
        natsMsg* m = NULL;
        must (natsConnection_RequestString (&m, app, "service", "", WAIT));
        printf (" %s", natsMsg_GetData (m));
        natsMsg_Destroy (m);
    }
    printf ("\n");
    natsSubscription_Destroy (sub);
    natsConnection_Destroy (app);
    natsConnection_Destroy (admin);
    natsConnection_Destroy (service);
}

static void waitForEvent (void) {
    for (int i = 0; i < 2000 && !happened; i++) {
        nats_Sleep (10);
    }
    printf (" %s", happened ? "yes" : "no");
    happened = false;
}

int main (void) {
    setvbuf (stdout, NULL, _IOLBF, 0);
    must (tryConnect (&nc, optionsFor ("OPEN")));
    must (tryConnect (&other, optionsFor ("OPEN")));
    natsSubscription *sub, *rest;
    natsMsg* m = NULL;

    printf ("server: %d %s\n", (int)natsConnection_GetMaxPayload (nc),
    text (natsConnection_HasHeaderSupport (nc)));

    must (natsConnection_SubscribeSync (&sub, nc, "ps.a"));
    must (natsConnection_Flush (nc));
    must (natsConnection_PublishString (other, "ps.a", "hello"));
    must (natsConnection_PublishRequestString (other, "ps.a", "reply.to", ""));
    printf ("publish and subscribe:");
    printMessages (sub, 2);
    printf ("\n");

    must (natsConnection_SubscribeSync (&sub, nc, "wild.*.x"));
    must (natsConnection_SubscribeSync (&rest, nc, "wild.>"));
    must (natsConnection_Flush (nc));
    must (natsConnection_PublishString (other, "wild", ""));
    must (natsConnection_PublishString (other, "wild.a", ""));
    must (natsConnection_PublishString (other, "wild.a.x", ""));
    must (natsConnection_PublishString (other, "wild.a.b.x", ""));
    printf ("wildcards:");
    printMessages (sub, 1);
    printMessages (rest, 3);
    printf ("\n");

    must (natsConnection_SubscribeSync (&sub, nc, "order"));
    must (natsConnection_Flush (nc));
    int inOrder = 0;
    for (int i = 0; i < 20000; i++) {
        must (natsConnection_Publish (other, "order", &i, sizeof (i)));
    }
    for (int i = 0; i < 20000; i++) {
        must (natsSubscription_NextMsg (&m, sub, WAIT));
        int value;
        memcpy (&value, natsMsg_GetData (m), sizeof (value));
        inOrder += value == i;
        natsMsg_Destroy (m);
    }
    natsSubscription_Destroy (sub);
    printf ("order of 20000 messages: %d\n", inOrder);

    natsSubscription* members[3];
    for (int i = 0; i < 3; i++) {
        must (natsConnection_QueueSubscribeSync (&members[i], nc, "queue.a", "workers"));
    }
    must (natsConnection_Flush (nc));
    for (int i = 0; i < 300; i++) {
        must (natsConnection_PublishString (other, "queue.a", ""));
    }
    must (natsConnection_Flush (other));
    must (natsConnection_Flush (nc));
    int64_t total = 0;
    bool allBusy  = true;
    for (int i = 0; i < 3; i++) {
        uint64_t count = 0;
        must (natsSubscription_QueuedMsgs (members[i], &count));
        total += count;
        allBusy &= count > 0;
        natsSubscription_Destroy (members[i]);
    }
    printf ("queue group: %d %d\n", (int)total, allBusy);

    must (natsConnection_Subscribe (&sub, nc, "service", answer, NULL));
    must (natsConnection_Flush (nc));
    must (natsConnection_RequestString (&m, other, "service", "x", WAIT));
    printf ("request and reply: %s\n", natsMsg_GetData (m));
    natsMsg_Destroy (m);
    natsSubscription_Destroy (sub);
    m = NULL;
    printf ("request without responders: %s\n",
    text (natsConnection_RequestString (&m, other, "nobody", "", WAIT)));

    must (natsConnection_SubscribeSync (&sub, nc, "headers"));
    must (natsConnection_Flush (nc));
    must (natsMsg_Create (&m, "headers", NULL, "body", 4));
    must (natsMsgHeader_Add (m, "A", "1"));
    must (natsMsgHeader_Add (m, "A", "2"));
    must (natsConnection_PublishMsg (other, m));
    natsMsg_Destroy (m);
    must (natsSubscription_NextMsg (&m, sub, WAIT));
    const char** values;
    int count;
    must (natsMsgHeader_Values (m, "A", &values, &count));
    printf ("headers: %d %s %s %.4s\n", count, values[0], values[1], natsMsg_GetData (m));
    free ((void*)values);
    natsMsg_Destroy (m);
    natsSubscription_Destroy (sub);

    must (natsConnection_SubscribeSync (&sub, nc, "max"));
    must (natsSubscription_AutoUnsubscribe (sub, 3));
    must (natsConnection_Flush (nc));
    for (int i = 0; i < 5; i++) {
        must (natsConnection_PublishString (other, "max", ""));
    }
    must (natsConnection_Flush (other));
    int received = 0;
    natsStatus status;
    while ((status = natsSubscription_NextMsg (&m, sub, 500)) == NATS_OK) {
        natsMsg_Destroy (m);
        received++;
    }
    printf ("unsubscribe after 3: %d %s\n", received, text (status));
    natsSubscription_Destroy (sub);

    const int64_t size = natsConnection_GetMaxPayload (nc);
    char* data         = malloc (size);
    memset (data, 'x', size);
    must (natsConnection_SubscribeSync (&sub, nc, "large"));
    must (natsConnection_Flush (nc));
    must (natsConnection_Publish (other, "large", data, (int)size));
    must (natsSubscription_NextMsg (&m, sub, WAIT));
    printf ("largest payload: %d\n",
    natsMsg_GetDataLength (m) == size && memcmp (natsMsg_GetData (m), data, size) == 0);
    natsMsg_Destroy (m);
    natsSubscription_Destroy (sub);
    free (data);

    login ("user", "USER", "bob", "s3cret", NULL);
    login ("wrong password", "USER", "bob", "x", NULL);
    login ("no user", "USER", NULL, NULL, NULL);
    login ("token", "TOKEN", NULL, NULL, "t0ken");
    login ("wrong token", "TOKEN", NULL, NULL, "x");
    login ("encrypted password", "USERS", "admin", "s3cret", NULL);
    login ("wrong encrypted password", "USERS", "admin", "x", NULL);
    login ("unknown user", "USERS", "eve", "a", NULL);
    login ("default user", "USERS", NULL, NULL, NULL);
    loginWithKey ("nkey", "NATS_KEY_OF_USER", "NATS_SEED_OF_USER");
    loginWithKey ("unknown nkey", "NATS_KEY_OF_STRANGER", "NATS_SEED_OF_STRANGER");
    loginWithKey ("wrong signature", "NATS_KEY_OF_USER", "NATS_SEED_OF_STRANGER");
    login ("password next to nkeys", "NKEY", "bob", "b", NULL);
    login ("no nkey", "NKEY", NULL, NULL, NULL);
    login ("default nkey", "NKEY_DEFAULT", NULL, NULL, NULL);
    permissions ();
    accounts ();
    systemAccount ();
    sharing ();

    streams ();
    direct ();
    keyValue ();
    mirrors ();
    consumers ();
    pushConsumers ();
    streamOfAnotherAccount ();

    // This version can not do the handshake before the INFO.
    tls ("tls", "TLS", true, false);
    tls ("tls with a certificate", "TLS_VERIFY", true, true);
    tls ("user from the certificate", "TLS_MAP", true, true);
    tls ("optional tls", "TLS_OPTIONAL", true, false);
    tls ("tls with an unknown authority", "TLS", false, false);
    tls ("tls without a certificate", "TLS_VERIFY", true, false);

    natsConnection* c;
    natsOptions* options = optionsFor ("LAME_DUCK");
    must (natsOptions_SetLameDuckModeCB (options, onEvent, NULL));
    must (tryConnect (&c, options));
    must (natsConnection_Flush (c));
    nats_Sleep (100);
    printf ("@lame_duck\n");
    printf ("lame duck mode:");
    waitForEvent ();
    printf (" %s", text (natsConnection_Flush (c)));
    for (int i = 0; i < 2000 && !natsConnection_IsClosed (c); i++) {
        nats_Sleep (10);
    }
    printf (" closed: %d\n", natsConnection_IsClosed (c));
    natsConnection_Destroy (c);

    options = optionsFor ("RESTART");
    must (natsOptions_SetAllowReconnect (options, true));
    must (natsOptions_SetReconnectWait (options, 50));
    must (natsOptions_SetMaxReconnect (options, 1000));
    must (natsOptions_SetReconnectedCB (options, onEvent, NULL));
    must (tryConnect (&c, options));
    must (natsConnection_SubscribeSync (&sub, c, "again"));
    jsCtx* js = NULL;
    must (natsConnection_JetStream (&js, c, NULL));
    jsStreamConfig config;
    must (jsStreamConfig_Init (&config));
    config.Name = "KEPT";
    must (js_AddStream (NULL, js, &config, NULL, NULL));
    printf ("before a restart:");
    store (js, "KEPT", "one", "1", NULL);
    store (js, "KEPT", "two", "2", NULL);
    natsSubscription* worker;
    natsMsgList list;
    must (js_PullSubscribe (&worker, js, "KEPT", "D", NULL, NULL, NULL));
    must (natsSubscription_Fetch (&list, worker, 1, 2000, NULL));
    must (natsMsg_AckSync (list.Msgs[0], NULL, NULL));
    natsMsgList_Destroy (&list);
    printf ("\n@restart\n");
    printf ("reconnect:");
    waitForEvent ();
    must (natsConnection_PublishString (c, "again", "back"));
    printMessages (sub, 1);
    store (js, "KEPT", "two", "2", NULL);
    store (js, "KEPT", "three", NULL, NULL);
    jsStreamInfo* info = NULL;
    must (js_GetStreamInfo (&info, js, "KEPT", NULL, NULL));
    printState (info);
    jsStreamInfo_Destroy (info);
    must (natsSubscription_Fetch (&list, worker, 1, 2000, NULL));
    printConsumed (list.Msgs[0]);
    natsMsgList_Destroy (&list);
    natsSubscription_Destroy (worker);
    printf ("\n");
    jsCtx_Destroy (js);
    natsConnection_Destroy (c);

    natsConnection_Destroy (nc);
    natsConnection_Destroy (other);
    nats_Close ();
    printf ("done\n");
    return 0;
}
