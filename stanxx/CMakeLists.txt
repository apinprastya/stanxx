cmake_minimum_required(VERSION 3.10)

project(stanxx VERSION 0.0.1 LANGUAGES CXX)

set(CMAKE_CXX_STANDARD 23)
set(CMAKE_CXX_STANDARD_REQUIRED ON)

find_package(spdlog REQUIRED)
find_package(Threads REQUIRED)

add_library(${PROJECT_NAME} STATIC
    server.cpp
    transport_tcp.cpp
    client.cpp
    publisher.cpp
    message_headers.cpp
    json_object.cpp
    timestamp.cpp
    stream_config.cpp
    source_config.cpp
    stream_source.cpp
    subject_set.cpp
    message_store.cpp
    message_index.cpp
    sequence_list.cpp
    message_log.cpp
    log_format.cpp
    file.cpp
    counter.cpp
    open_batches.cpp
    fast_batches.cpp
    schedule.cpp
    pending_schedules.cpp
    stream.cpp
    duration.cpp
    consumer_config.cpp
    consumer.cpp
    consumers.cpp
    consumer_state.cpp
    consumer_log.cpp
    consumer_api.cpp
    direct_get.cpp
    s2.cpp
    stream_archive.cpp
    stream_backup.cpp
    jetstream.cpp
    parser.cpp
    subscriber.cpp
    subject_transform.cpp
    service_replies.cpp
    account.cpp
    shard.cpp
    info.cpp
    nkey.cpp
    config.cpp
    options.cpp
    program.cpp
    unused_memory.cpp
    tls.cpp
    websocket.cpp
    http.cpp
    http_server.cpp
    monitor_pages.cpp
    system.cpp
    permissions.cpp
    credentials.cpp
    distinguished_name.cpp
)

target_include_directories(${PROJECT_NAME} PUBLIC ${CMAKE_CURRENT_SOURCE_DIR})

if(STANXX_PORTABLE)
    # Every distribution has other versions of these two, so they become a part of the program.
    # Not the C++ library: that of Ubuntu 24.04 can not read the time zones of Debian.
    set(LOGGING spdlog::spdlog_header_only)
    target_compile_definitions(${PROJECT_NAME} PUBLIC FMT_HEADER_ONLY=1)
else()
    set(LOGGING spdlog::spdlog)
endif()

target_link_libraries(${PROJECT_NAME} ${LOGGING} Threads::Threads OpenSSL::SSL OpenSSL::Crypto crypt)
