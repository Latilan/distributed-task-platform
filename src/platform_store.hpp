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
    PlatformStore(DatabaseConfig configuration, unsigned int lease_seconds);
    ~PlatformStore();
    PlatformStore(const PlatformStore&) = delete;
    PlatformStore& operator=(const PlatformStore&) = delete;
    taskplatform::Reply handle(const taskplatform::Request& request);

private:
    class Impl;
    std::unique_ptr<Impl> implementation_;
};

}  // namespace platform
