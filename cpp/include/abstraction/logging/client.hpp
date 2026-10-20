#pragma once
#include <abstraction/logging/rec.h>
#include <abstraction/ipc/frame.hpp>
#include <optional>

namespace abstraction::logging {

namespace detail {
// One connection to the logging provider: the caller's waiting budget, else
// two seconds, with its cancellation and expected server.
inline ipc::FrameTransport transport(const std::string& endpoint, const std::optional<ipc::Deadline>& deadline,
                                     const ipc::CancellationToken& cancellation,
                                     const std::optional<ipc::ServerExpectation>& server) {
    auto transport = deadline ? ipc::FrameTransport(endpoint, *deadline, ipc::kDefaultMaxFrame)
                              : ipc::FrameTransport(endpoint, 2000, ipc::kDefaultMaxFrame);
    return transport.with_cancellation(cancellation).with_server_expectation(server);
}
}

// A capability client: no sink, store, listener, or fallback provider.
// Resolve a sink or deliberately supply its endpoint before constructing it;
// an application logs through make_async_handler (async_handler.hpp).
class Logger {
public:
    explicit Logger(std::string endpoint) : endpoint_(std::move(endpoint)) {}

    // Explicit operation scope; copies retain the same absolute deadline.
    Logger(std::string endpoint, ipc::Deadline deadline)
        : endpoint_(std::move(endpoint)), deadline_(deadline) {}

    void write(const Record& record) const {
        auto transport = detail::transport(endpoint_, deadline_, cancellation_, server_);
        SinkClient<ipc::FrameTransport> client(transport);
        client.write(record);
    }
    Logger with_server_expectation(std::optional<ipc::ServerExpectation> server) const {auto copy=*this;copy.server_=std::move(server);return copy;}
 Logger with_cancellation(ipc::CancellationToken token) const {
        auto scoped = *this;
        scoped.cancellation_ = std::move(token);
        return scoped;
    }
private:
    std::string endpoint_;
    std::optional<ipc::Deadline> deadline_;
    ipc::CancellationToken cancellation_;
 std::optional<ipc::ServerExpectation> server_;
};
// A history binding retains its provider and optional caller waiting budget.
class History {
private:
 // client runs one call on a reader over a fresh connection; the connection
 // lives until the call returns.
 template<class Call> auto client(Call call) const {
  auto transport=detail::transport(endpoint_,deadline_,cancellation_,server_);
  HistoryReaderClient<ipc::FrameTransport> reader(transport);
  return call(reader);
 }
public:
 explicit History(std::string endpoint):endpoint_(std::move(endpoint)) {}
 History(std::string endpoint,ipc::Deadline deadline):endpoint_(std::move(endpoint)),deadline_(deadline) {}
 Page read(const std::string& cursor, std::int64_t max_records=64, std::int64_t max_bytes=65536) const {
  return client([&](auto& reader){return reader.read(cursor,max_records,max_bytes);});
 }
 // The provider's retained-history usage under the same authorization as
 // read; an earlier reader@1 refuses it as unknown_method.
 HistoryUsageResult usage() const {
  return client([](auto& reader){return reader.usage();});
 }
 History with_server_expectation(std::optional<ipc::ServerExpectation> server) const {auto copy=*this;copy.server_=std::move(server);return copy;}
 History with_cancellation(ipc::CancellationToken token) const {
  auto scoped=*this;scoped.cancellation_=std::move(token);return scoped;
 }
private:
 std::string endpoint_;
 std::optional<ipc::Deadline> deadline_;
 ipc::CancellationToken cancellation_;
 std::optional<ipc::ServerExpectation> server_;
};

// Bounded long-poll observation of the selected history instance.
class Observer {
public:
 explicit Observer(std::string endpoint):endpoint_(std::move(endpoint)) {}
 Observer(std::string endpoint,ipc::Deadline deadline):endpoint_(std::move(endpoint)),deadline_(deadline) {}
 Page observe(const std::string& cursor,std::int64_t max_records=64,std::int64_t max_bytes=65536,std::int64_t wait_ms=0)const {
  if(wait_ms<0||wait_ms>30000)throw std::invalid_argument("logging: wait_ms must be 0..30000");
  auto transport=detail::transport(endpoint_,deadline_,cancellation_,server_);
  HistoryObserverClient<ipc::FrameTransport> client(transport);
  return client.observe(cursor,max_records,max_bytes,wait_ms);
 }
 Observer with_server_expectation(std::optional<ipc::ServerExpectation> server) const {auto copy=*this;copy.server_=std::move(server);return copy;}
 Observer with_cancellation(ipc::CancellationToken token)const {auto copy=*this;copy.cancellation_=std::move(token);return copy;}
private:
 std::string endpoint_;
 std::optional<ipc::Deadline> deadline_;
 ipc::CancellationToken cancellation_;
 std::optional<ipc::ServerExpectation> server_;
};
}
