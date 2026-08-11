#pragma once

#include <string>
#include <memory>
#include "config.hpp"
#include "query_engine.hpp"

namespace compactor {

class FlightServer {
public:
    FlightServer(QueryEngine& engine, const ServerConfig& config);
    ~FlightServer();
    
    void start();  // Blocking
    void stop();
    
    int port() const;
    
private:
    struct Impl;
    std::unique_ptr<Impl> impl_;
};

} // namespace compactor
