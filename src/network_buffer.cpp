#include "network_buffer.hpp"

#include <sys/uio.h>

#include <algorithm>
#include <array>
#include <cerrno>

namespace platform {

NetworkBuffer::NetworkBuffer(std::size_t max_bytes)
    : limit_(max_bytes), storage_(std::min<std::size_t>(max_bytes, 1024)) {}

ssize_t NetworkBuffer::read_from(int fd) {
    if (written_ == limit_) {
        errno = EMSGSIZE;
        return -1;
    }
    std::array<char, 8192> overflow;
    const auto available = storage_.size() - written_;
    const auto extra = std::min(overflow.size(), limit_ - written_ - available);
    iovec regions[2]{{storage_.data() + written_, available}, {overflow.data(), extra}};
    const auto count = readv(fd, regions, extra == 0 ? 1 : 2);
    if (count <= 0) return count;
    const auto appended = static_cast<std::size_t>(count);
    if (appended > available) {
        const auto size = std::min(limit_, std::max(storage_.size() * 2, written_ + appended));
        storage_.resize(size);
        std::copy_n(overflow.data(), appended - available, storage_.data() + written_ + available);
    }
    written_ += appended;
    return count;
}

}  // namespace platform
