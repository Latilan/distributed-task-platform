#pragma once

#include "platform.pb.h"

#include <memory>
#include <string>

namespace platform {

struct DatabaseConfig {
    std::string host;
    unsigned int port;
    std::string user;
    std::string password;
    std::string database;
    std::string socket_path;
};

class PlatformStore {
public:
    PlatformStore(const DatabaseConfig& configuration, unsigned int lease_seconds, std::size_t pool_size);
    ~PlatformStore();
    PlatformStore(const PlatformStore&) = delete;
    PlatformStore& operator=(const PlatformStore&) = delete;
    taskplatform::Reply handle(const taskplatform::Request& request);

private:
    class Pool;
    std::unique_ptr<Pool> pool_;
};

}  // namespace platform
