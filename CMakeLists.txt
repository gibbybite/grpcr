cmake_minimum_required(VERSION 3.16)

project(grpcr)

set(CMAKE_EXPORT_COMPILE_COMMANDS ON)
find_package(gRPC CONFIG REQUIRED)

add_library(rserve-client SHARED
  src/rserve-client/rexp.c
  src/rserve-client/rlist.c
  src/rserve-client/rserve.c
  src/rserve-client/utilities.c)

add_executable(server src/server.cc)
target_link_libraries(server 
  rserve-client
  absl::flags
  absl::flags_parse
  absl::log_initialize
  gRPC::grpc++)
