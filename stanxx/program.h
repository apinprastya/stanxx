#pragma once

#include "config.h"
#include <span>

namespace stanxx {

// The whole server program: takes the command line, runs a server until it is
// stopped by a signal, and returns the exit code.
int runProgram (std::span<const char* const> commandLine, const Environment& environment);

} // namespace stanxx
