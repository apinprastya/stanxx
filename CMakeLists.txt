cmake_minimum_required(VERSION 3.10)
project(stanxxProject LANGUAGES CXX)

set(CMAKE_CXX_STANDARD 23)

# For programs that run on other machines than the one that builds them.
option(STANXX_PORTABLE "Support older CPUs, and need fewer libraries" OFF)
if(NOT STANXX_PORTABLE)
    set(STANXX_CPU "-march=native")
elseif(CMAKE_SYSTEM_PROCESSOR STREQUAL "x86_64")
    set(STANXX_CPU "-march=x86-64-v2")
endif()
set(CMAKE_CXX_FLAGS_RELEASE "-O3 -DNDEBUG ${STANXX_CPU}")

# Older versions lack functions that tls.cpp uses.
find_package(OpenSSL 3.0 REQUIRED)

enable_testing()

add_subdirectory(stanxx)
add_subdirectory(stanxx-server)
add_subdirectory(tests)
add_subdirectory(benchmarks)