cmake_minimum_required(VERSION 3.10)
project(stanxxProject LANGUAGES CXX)

set(CMAKE_CXX_STANDARD 23)
set(CMAKE_CXX_FLAGS_RELEASE "-O3")
set(CMAKE_CXX_FLAGS_RELEASE "${CMAKE_CXX_FLAGS_RELEASE} -DNDEBUG -march=native")

# Older versions lack functions that tls.cpp uses.
find_package(OpenSSL 3.0 REQUIRED)

enable_testing()

add_subdirectory(stanxx)
add_subdirectory(stanxx-server)
add_subdirectory(tests)
add_subdirectory(benchmarks)