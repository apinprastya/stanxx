#include "program.h"
#include <cstdlib>

int main (int argc, char** argv) {
    return stanxx::runProgram (std::span<const char* const> (argv, argc),
    [] (const char* name) { return std::getenv (name); });
}
