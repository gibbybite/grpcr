message("Loading gRPC service(s) to Rserve as OCAP(s)...")

suppressPackageStartupMessages({
  library(RProtoBuf)
  library(Rserve)
})

RProtoBuf::readProtoFiles("proto/helloworld.proto")

services <- list(
  helloworld.Greeter = list(
    SayHello = function(request) {
      message <- helloworld.HelloRequest$read(request)
      response <- new(helloworld.HelloReply)
      response$message <- sprintf("Hello %s", message$name)
      serialize(response, NULL)
    }
  )
)

rserve_init <- function(services) {
  ocaps <- list()
  for (service in names(services)) {
    for (method in names(services[[service]])) {
      ocaps[[paste(service, method, sep = "/")]] <-
        ocap(services[[service]][[method]])
    }
  }
  function() ocap(function() ocaps)
}

oc.init <- rserve_init(services)

message("Successfully loaded gRPC service(s) to Rserve as OCAP(s).")
