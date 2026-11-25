#include "schedule/command.hpp"

#include <iostream>
#include <vector>

int main(int argc, char** argv)
{
    std::iostream::sync_with_stdio(false);
    std::vector<std::string_view> arguments;
    for (int index = 1; index < argc; ++index) {
        arguments.emplace_back(argv[index]);
    }
    return fq::command(arguments, std::cout, std::cerr);
}
