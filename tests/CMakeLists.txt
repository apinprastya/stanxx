cmake_minimum_required(VERSION 3.10)

# Find GTest (assumes you've installed it or use FetchContent)
find_package(GTest REQUIRED)

foreach(name test_message_parser test_subject test_subscriber test_client)
    add_executable(${name} ${name}.cpp)
    target_link_libraries(${name} PRIVATE stanxx GTest::gtest GTest::gtest_main)
    add_test(NAME ${name} COMMAND ${name})
endforeach()
