#pragma once

#include <iosfwd>
#include <span>
#include <string_view>

namespace fq {
int command(std::span<const std::string_view> argv, std::ostream& output, std::ostream& errors);
}
