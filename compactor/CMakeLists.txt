cmake_minimum_required(VERSION 3.16)
project(iceberg_compactor VERSION 0.1.0 LANGUAGES CXX)

set(CMAKE_CXX_STANDARD 17)
set(CMAKE_CXX_STANDARD_REQUIRED ON)
set(CMAKE_EXPORT_COMPILE_COMMANDS ON)

# Find required packages
find_package(CURL REQUIRED)
find_package(nlohmann_json 3.11 REQUIRED)

# Apache Arrow for IPC serialization
find_package(Arrow QUIET)
find_package(ArrowFlight QUIET)

if(Arrow_FOUND AND ArrowFlight_FOUND)
    message(STATUS "Found Arrow: ${Arrow_VERSION}")
    message(STATUS "Found ArrowFlight")
    set(HAVE_ARROW TRUE)
else()
    if(Arrow_FOUND)
        message(STATUS "Found Arrow but ArrowFlight not found - Flight server disabled")
    else()
        message(STATUS "Arrow not found - using fallback format")
    endif()
    set(HAVE_ARROW FALSE)
endif()

# DuckDB - fetch if not found
include(FetchContent)
FetchContent_Declare(
    duckdb
    GIT_REPOSITORY https://github.com/duckdb/duckdb.git
    GIT_TAG v1.2.2
    GIT_SHALLOW TRUE
)
FetchContent_MakeAvailable(duckdb)

# httplib for HTTP server
FetchContent_Declare(
    httplib
    GIT_REPOSITORY https://github.com/yhirose/cpp-httplib.git
    GIT_TAG v0.18.3
    GIT_SHALLOW TRUE
)
FetchContent_MakeAvailable(httplib)

# Main executable (v2 - partition-aware)
add_executable(iceberg_compactor
    src/main.cpp
    src/config.cpp
    src/query_engine.cpp
    src/api_server.cpp
    src/flight_server.cpp
    src/iceberg_client.cpp
    src/compactor_base.cpp
    src/compactor_v3.cpp
    src/compactor_v4.cpp
    src/storage.cpp
)

target_include_directories(iceberg_compactor PRIVATE
    ${CMAKE_CURRENT_SOURCE_DIR}/include
)

target_link_libraries(iceberg_compactor PRIVATE
    duckdb
    httplib::httplib
    CURL::libcurl
    nlohmann_json::nlohmann_json
)

if(HAVE_ARROW)
    target_link_libraries(iceberg_compactor PRIVATE 
        Arrow::arrow_shared 
        ArrowFlight::arrow_flight_shared)
    target_compile_definitions(iceberg_compactor PRIVATE HAVE_ARROW=1)
endif()

# Install
install(TARGETS iceberg_compactor RUNTIME DESTINATION bin)
