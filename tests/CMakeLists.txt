cmake_minimum_required(VERSION 3.10)

# Find GTest (assumes you've installed it or use FetchContent)
find_package(GTest REQUIRED)

foreach(name test_message_parser test_subject test_subject_set test_subject_transform test_service_replies test_sharing test_subscriber test_account test_shard test_client test_permissions test_credentials test_nkey test_info test_config test_options test_program test_unused_memory test_server test_tls test_http test_http_server test_websocket test_system test_message_headers test_json_object test_timestamp test_stream_config test_source_config test_message_index test_message_store test_log_format test_message_log test_counter test_open_batches test_fast_batches test_schedule test_pending_schedules test_stream test_direct_get test_s2 test_stream_archive test_stream_backup test_duration test_consumer_config test_consumer_state test_consumer_log test_consumer test_consumers test_jetstream test_jetstream_consumers test_stream_source test_jetstream_sources)
    add_executable(${name} ${name}.cpp)
    target_link_libraries(${name} PRIVATE stanxx GTest::gtest GTest::gtest_main)
    add_test(NAME ${name} COMMAND ${name})
    set_tests_properties(${name} PROPERTIES TIMEOUT 120)
endforeach()
