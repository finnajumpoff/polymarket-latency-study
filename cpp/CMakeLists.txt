cmake_minimum_required(VERSION 3.20)
project(polylag_cpp CXX)

set(CMAKE_CXX_STANDARD 20)
set(CMAKE_CXX_STANDARD_REQUIRED ON)
if(NOT CMAKE_BUILD_TYPE)
  set(CMAKE_BUILD_TYPE Release)
endif()
set(CMAKE_CXX_FLAGS_RELEASE "-O2 -march=native -DNDEBUG")
add_compile_options(-Wall -Wextra -Wno-unused-parameter)

find_package(Boost 1.81 REQUIRED)            # Beast + Asio, header-only
find_package(OpenSSL REQUIRED)
find_package(ZLIB REQUIRED)
find_package(Threads REQUIRED)
find_package(simdjson QUIET)
if(NOT simdjson_FOUND)
  include(FetchContent)
  FetchContent_Declare(simdjson GIT_REPOSITORY https://github.com/simdjson/simdjson.git GIT_TAG v3.6.4)
  FetchContent_MakeAvailable(simdjson)
endif()

add_library(plcommon STATIC src/common/net.cpp)
target_include_directories(plcommon PUBLIC src)
target_compile_definitions(plcommon PUBLIC BOOST_ASIO_NO_DEPRECATED)
target_link_libraries(plcommon PUBLIC Boost::headers OpenSSL::SSL OpenSSL::Crypto ZLIB::ZLIB
                      simdjson::simdjson Threads::Threads)

add_executable(feedrace src/feedrace/main.cpp)
target_link_libraries(feedrace PRIVATE plcommon)

add_executable(bot src/bot/main.cpp src/bot/engine.cpp)
target_link_libraries(bot PRIVATE plcommon)
