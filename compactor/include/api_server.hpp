#pragma once

#include <string>
#include <memory>
#include <functional>
#include "config.hpp"
#include "query_engine.hpp"

namespace compactor {

class ApiServer {
public:
    ApiServer(QueryEngine& engine, const ServerConfig& config);
    ~ApiServer();
    
    void start();
    void stop();
    
private:
    struct Impl;
    std::unique_ptr<Impl> impl_;
};

} // namespace compactor
