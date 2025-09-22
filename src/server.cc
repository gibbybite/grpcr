#include <condition_variable>
#include <cstdlib>
#include <iostream>
#include <mutex>
#include <queue>
#include <string>
#include <thread>

#include <grpcpp/grpcpp.h>
#include <grpcpp/health_check_service_interface.h>
#include <grpcpp/generic/callback_generic_service.h>

#include "absl/flags/flag.h"
#include "absl/flags/parse.h"
#include "absl/log/initialize.h"
#include "absl/strings/str_format.h"
#include "absl/synchronization/mutex.h"

extern "C" {

#include "rserve-client/rexp.h"
#include "rserve-client/rlist.h"
#include "rserve-client/rserve.h"
#include "rserve-client/utilities.h"

}

ABSL_FLAG(uint16_t, port, 50051, "Server port for the service");

using grpc::ByteBuffer;
using grpc::CallbackGenericService;
using grpc::CallbackServerContext;
using grpc::GenericCallbackServerContext;
using grpc::SerializationTraits;
using grpc::Server;
using grpc::ServerBuilder;
using grpc::ServerGenericBidiReactor;
using grpc::Status;
using grpc::StatusCode;

struct RServe {
    RConnection conn;
    REXP ocaps;
};

// Thread-safe queue of Rserve connection objects
// https://www.geeksforgeeks.org/dsa/implement-thread-safe-queue-in-c/
class RConnQueue {
private:
    // Underlying queue
    std::queue<RConnection> m_queue;

    // mutex for thread synchronization
    std::mutex m_mutex;

    // Condition variable for signaling
    std::condition_variable m_cond;

public:
    // Pushes an element to the queue
    void push(RConnection item)
    {
        // Acquire lock
        std::unique_lock<std::mutex> lock(m_mutex);

        // Add item
        m_queue.push(item);

        // Notify one thread that
        // is waiting
        m_cond.notify_one();
    }

    // Pops an element off the queue
    RConnection pop()
    {
        // acquire lock
        std::unique_lock<std::mutex> lock(m_mutex);

        // wait until queue is not empty
        m_cond.wait(lock,
                    [this]() { return !m_queue.empty(); });

        // retrieve item
        RConnection item = m_queue.front();
        m_queue.pop();

        // return item
        return item;
    }
};

template <>
class grpc::SerializationTraits<REXP> {
  public:
    // Deserialize a ByteBuffer into a XT_RAW REXP
    static Status Deserialize(ByteBuffer* buffer, REXP* msg) {
      if (!buffer || !msg) {
        return Status(StatusCode::INVALID_ARGUMENT, "Null buffer or REXP pointer.");
      }

      grpc::Slice slice;

      Status status = buffer->DumpToSingleSlice(&slice);
      if (!status.ok()) {
        return status;
      }

      rawrexp_init(msg, (char *)slice.begin(), (char *)slice.end());
      
      return Status::OK;
    }

    // Serialize XT_RAW REXP into a ByteBuffer
    static Status Serialize(const REXP& msg, ByteBuffer* buffer, bool* own_buffer) {

      grpc::Slice slice((char *)msg.data, rawrexp_size(&msg));

      *buffer = grpc::ByteBuffer(&slice, 1);
      *own_buffer = true; // Indicate that the caller owns the ByteBuffer

      return Status::OK;
    }
};

// Logic and data behind the server's behavior.
class RserveServiceImpl final : public CallbackGenericService {

  public:
  RserveServiceImpl() {
    std::string server_address("127.0.0.1");
    RConnection conn;
    int ret;

    for (int i = 0; i < 1; ++i) {
      if ((ret = rserve_connect(&conn, (char *)server_address.c_str(), 6311)) == 0) {
        printf("Successfully connected to Rserve\n");
      } else {
        printf("Rserve error: %s\n", rserve_error(ret));
        printf("Failed to estabilish connection\n");
      }
      m_conn_queue.push(conn);
    }
  }

  ~RserveServiceImpl() {
    RConnection conn;
    for (int i = 0; i < 1; ++i) {
      conn = m_conn_queue.pop();
      rserve_disconnect(&conn);
      printf("Successfully disconnected from Rserve\n");
    }
  }

  private:
  ServerGenericBidiReactor* CreateReactor(
      GenericCallbackServerContext* context) override {
    if (context->method() == "/helloworld.Greeter/SayHello") {
      // Let the Rserve reactor handle this now on
      return new RserveReactor(this);
    } else {
      // Forward this to the implementation of the base class returning
      // UNIMPLEMENTED.
      return CallbackGenericService::CreateReactor(context);
    }
  }

  class RserveReactor : public ServerGenericBidiReactor {
   public:
    RserveReactor(RserveServiceImpl *service) { 
      m_service = service;
      StartRead(&m_request); 
    }

   private:
    // Call Rserve
    Status RserveRequest(REXP& request, REXP* reply) {
      RConnection conn = m_service->m_conn_queue.pop();

      int ret;
      Status result;
      REXP rx, ocap, call = { XT_NULL, NULL, NULL }, payload[1];

      // Copy Rserve capabilities
      rexp_copy(&ocap, &conn.capabilities);

      // Create call
      assign_call(&call, &ocap, NULL, 0);

      // Query gRPC service methods
      if ((ret = rserve_callocap(&conn, &call, &rx)) != 0) {
        printf("Rserve error: %s\n", rserve_error(ret));
        printf("Failed to return call to OCAP\n");
      }

      // Copy gRPC method
      std::string method("helloworld.Greeter/SayHello");
      rexp_copy(&ocap, rlist_get((RList *)rx.data, (char *)method.c_str()));

      // Clear REXPs
      rexp_clear(&rx);
      rexp_clear(&call);

      // Copy the request (eliminate this copy...)
      rexp_copy(payload, &request);

      // Create gRPC method call
      assign_call(&call, &ocap, payload, 1);

      // Call gRPC method
      if ((ret = rserve_callocap(&conn, &call, &rx)) != 0) {
        printf("Rserve error: %s\n", rserve_error(ret));
        printf("Failed to return call to OCAP\n");
      }

      // Clear call
      rexp_clear(&call);

      *reply = rx;

      m_service->m_conn_queue.push(conn);

      return Status::OK;
    }

    // Handle (de)serialization and communication with Rserve
    void ProcessRequest() {
      Status result;

      // Deserialize a request message
      REXP request = { XT_NULL, 0, 0 };
      result =  grpc::SerializationTraits<REXP>::Deserialize(
          &m_request, &request);
      if (!result.ok()) {
        Finish(result);
        return;
      }

      // Call the Rserve handler
      REXP reply = { XT_NULL, 0, 0 };
      result = RserveRequest(request, &reply);
      if (!result.ok()) {
        Finish(result);
        return;
      }

      // Serialize a reply message
      bool own_buffer;
      result =  grpc::SerializationTraits<REXP>::Serialize(
          reply, &m_response, &own_buffer);
      if (!result.ok()) {
        Finish(result);
        return;
      }

      StartWrite(&m_response);
    }

    void OnDone() override {
      delete this;
    }

    void OnReadDone(bool ok) override {
      if (!ok) {
        return;
      }
      // Push blocking operations onto its own thread
      std::thread t(&RserveReactor::ProcessRequest, this);
      t.detach();
    }

    void OnWriteDone(bool ok) override {
      Finish(ok ? Status::OK : Status(StatusCode::UNKNOWN, "Unexpected failure"));
    }

    ByteBuffer m_request;
    ByteBuffer m_response;
    RserveServiceImpl *m_service;
  };

 private:
  absl::Mutex m_mutex;
  RConnQueue m_conn_queue;
};

void RunServer(uint16_t port) {
  std::string server_address = absl::StrFormat("0.0.0.0:%d", port);
  RserveServiceImpl service;
  grpc::EnableDefaultHealthCheckService(true);
  ServerBuilder builder;
  // Listen on the given address without any authentication mechanism.
  builder.AddListeningPort(server_address, grpc::InsecureServerCredentials());
  // Register "service" as the instance through which we'll communicate with
  // clients. In this case it corresponds to an *synchronous* service.
  builder.RegisterCallbackGenericService(&service);
  // Finally assemble the server.
  std::unique_ptr<Server> server(builder.BuildAndStart());
  std::cout << "Server listening on " << server_address << std::endl;

  // Wait for the server to shutdown. Note that some other thread must be
  // responsible for shutting down the server for this call to ever return.
  server->Wait();
}

int main(int argc, char** argv) {
  absl::ParseCommandLine(argc, argv);
  absl::InitializeLog();
  RunServer(absl::GetFlag(FLAGS_port));
  return 0;
}
