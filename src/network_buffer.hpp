#pragma once

#include <sys/types.h>

#include <cstddef>
#include <string_view>
#include <vector>

namespace platform {

// A bounded version of the mymuduo Buffer readv pattern.
class NetworkBuffer {
public:
    explicit NetworkBuffer(std::size_t max_bytes);
    ssize_t read_from(int fd);
    std::string_view readable() const { return {storage_.data() + begin_, written_ - begin_}; }
    void consume(std::size_t count);

private:
    const std::size_t limit_;
    std::vector<char> storage_;
    std::size_t begin_ = 0;
    std::size_t written_ = 0;
};

}  // namespace platform
