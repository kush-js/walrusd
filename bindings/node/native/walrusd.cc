// walrusd Node-API addon: a thin, data-oriented shim over the walrusd C ABI.
// It exposes exactly the runtime surface (read/write/version/close) with
// JSON envelopes. No raw SQLite pointers cross into JavaScript (spec §11,
// §18).
//
// write/read/readDsn run on a dedicated native executor. Blocking on
// leases, SQLite and LTX flush must not occupy Node's shared libuv pool.
#include <node_api.h>

#include <array>
#include <atomic>
#include <chrono>
#include <condition_variable>
#include <cstdint>
#include <cstring>
#include <limits>
#include <memory>
#include <mutex>
#include <new>
#include <system_error>
#include <thread>
#include <utility>

#include <dlfcn.h>

// The first successful load pins the Go library and publishes the whole
// table. All environments and all response owners use that same table.
using walrusd_call_t = char* (*)(uint64_t, char*, int, long long);
using walrusd_version_t = char* (*)();
using walrusd_close_t = char* (*)(uint64_t);
using walrusd_free_t = void (*)(char*);
using walrusd_init_t = uint64_t (*)(char*, int);

struct CoreAPI {
  walrusd_call_t write;
  walrusd_call_t read;
  walrusd_call_t read_dsn;
  walrusd_version_t version;
  walrusd_close_t close;
  walrusd_free_t free;
  walrusd_init_t init;
  walrusd_version_t init_error;
};

static std::atomic<const CoreAPI*> core_api{nullptr};

static napi_value walrusd_throw(napi_env env, const char* message) {
  napi_throw_error(env, nullptr, message);
  return nullptr;
}

static const CoreAPI* loaded_core(napi_env env) {
  const auto* api = core_api.load(std::memory_order_acquire);
  if (!api) walrusd_throw(env, "walrusd: shared library is not loaded");
  return api;
}

struct Utf8 {
  std::unique_ptr<char[]> data;
  int size = 0;
};

static bool read_utf8(napi_env env, napi_value value, Utf8& out) {
  size_t len;
  if (napi_get_value_string_utf8(env, value, nullptr, 0, &len) != napi_ok ||
      len > static_cast<size_t>(std::numeric_limits<int>::max())) {
    walrusd_throw(env, "walrusd: expected a string within the native request size limit");
    return false;
  }
  out.data.reset(new (std::nothrow) char[len + 1]);
  if (!out.data) {
    walrusd_throw(env, "walrusd: out of memory");
    return false;
  }
  if (napi_get_value_string_utf8(env, value, out.data.get(), len + 1, &len) != napi_ok) {
    walrusd_throw(env, "walrusd: cannot read request string");
    return false;
  }
  out.size = static_cast<int>(len);
  return true;
}

using CoreString = std::unique_ptr<char, walrusd_free_t>;

static napi_value to_js_string(napi_env env, CoreString res) {
  if (!res) return walrusd_throw(env, "walrusd: null response");
  napi_value out;
  if (napi_create_string_utf8(env, res.get(), NAPI_AUTO_LENGTH, &out) != napi_ok) {
    return walrusd_throw(env, "walrusd: cannot create response string");
  }
  return out;
}

// Admission covers queued, running and completed-but-undelivered calls.
// Even a caller that keeps the JS event loop busy cannot accumulate results.
static constexpr size_t kWorkerCount = 8;
static constexpr size_t kMaxCalls = 64;
static std::atomic<size_t> active_calls{0};

static bool admit_call() {
  size_t count = active_calls.load(std::memory_order_relaxed);
  while (count < kMaxCalls) {
    if (active_calls.compare_exchange_weak(count, count + 1, std::memory_order_relaxed)) {
      return true;
    }
  }
  return false;
}

static constexpr char kOverloaded[] =
    R"({"api_version":1,"ok":false,"error":{"class":"DB_NATIVE_OVERLOADED","message":"walrusd: native executor is saturated"}})";
static constexpr char kQueueDeadline[] =
    R"({"api_version":1,"ok":false,"error":{"class":"DB_REMOTE_UNAVAILABLE","message":"walrusd: request deadline expired in the native queue"}})";

struct CallWork {
  napi_threadsafe_function tsfn = nullptr;
  napi_deferred deferred = nullptr;
  walrusd_call_t call;
  uint64_t handle;
  int64_t deadline_ms;
  Utf8 request;
  CoreString result;
  bool expired = false;

  CallWork(walrusd_call_t call, walrusd_free_t free, uint64_t handle, int64_t deadline_ms)
      : call(call), handle(handle), deadline_ms(deadline_ms), result(nullptr, free) {}

  ~CallWork() {
    active_calls.fetch_sub(1, std::memory_order_relaxed);
  }

  // The executor and the environment cleanup hook each own a reference.
  // JS may handle the notification as soon as it is enqueued.
  std::atomic<unsigned> owners{1};
  std::mutex delivery_mu;
  bool producer_open = true;  // protected by delivery_mu

  void finish() {
    std::lock_guard<std::mutex> guard(delivery_mu);
    if (!producer_open) return;
    producer_open = false;
    const auto fn = tsfn;
    const auto status = napi_call_threadsafe_function(fn, nullptr, napi_tsfn_nonblocking);
    // napi_closing consumed the producer's acquisition; fn may be gone.
    if (status != napi_closing) napi_release_threadsafe_function(fn, napi_tsfn_release);
  }

  void abort() {
    std::lock_guard<std::mutex> guard(delivery_mu);
    if (producer_open) {
      producer_open = false;
      napi_release_threadsafe_function(tsfn, napi_tsfn_release);
    }
    // The environment's own acquisition can abort even after enqueue.
    napi_release_threadsafe_function(tsfn, napi_tsfn_abort);
  }
};

struct ReleaseCall {
  void operator()(CallWork* w) const noexcept {
    if (w->owners.fetch_sub(1, std::memory_order_acq_rel) == 1) delete w;
  }
};
using CallPtr = std::unique_ptr<CallWork, ReleaseCall>;

static void call_cleanup(void* data) {
  CallPtr work(static_cast<CallWork*>(data));
  work->abort();
}

static void call_deliver(napi_env env, napi_value, void* context, void*) {
  // After abort the TSFN can hand back a queued notification with no env.
  // It owns no payload; the cleanup hook already reclaimed the JS reference.
  if (!env) return;
  auto* w = static_cast<CallWork*>(context);
  if (napi_remove_env_cleanup_hook(env, call_cleanup, w) != napi_ok) return;
  CallPtr work(w);
  napi_release_threadsafe_function(w->tsfn, napi_tsfn_release);

  napi_value value;
  const char* response = w->expired ? kQueueDeadline : w->result.get();
  if (response && napi_create_string_utf8(env, response, NAPI_AUTO_LENGTH, &value) == napi_ok) {
    napi_resolve_deferred(env, w->deferred, value);
    return;
  }
  napi_value message;
  const char* error = response ? "walrusd: cannot create response string" : "walrusd: null response from core";
  if (napi_create_string_utf8(env, error, NAPI_AUTO_LENGTH, &message) == napi_ok &&
      napi_create_error(env, nullptr, message, &value) == napi_ok) {
    napi_reject_deferred(env, w->deferred, value);
  }
}

static void run_call(CallWork& w) {
  {
    std::lock_guard<std::mutex> guard(w.delivery_mu);
    if (!w.producer_open) return;  // The environment shut down while queued.
  }
  // The ABI takes an epoch deadline, not a budget to restart after dequeue.
  w.expired = w.deadline_ms > 0 &&
      w.deadline_ms <= std::chrono::duration_cast<std::chrono::milliseconds>(
                           std::chrono::system_clock::now().time_since_epoch()).count();
  if (!w.expired) {
    w.result.reset(w.call(w.handle, w.request.data.get(), w.request.size, w.deadline_ms));
  }
  w.request.data.reset();
  w.finish();
}

class Executor {
 public:
  void start() {
    for (auto& worker : workers_) worker = std::thread(&Executor::run, this);
  }

  ~Executor() {
    // Used if startup fails after creating some, but not all, workers.
    {
      std::lock_guard<std::mutex> guard(mu_);
      stopping_ = true;
    }
    ready_.notify_all();
    for (auto& worker : workers_) {
      if (worker.joinable()) worker.join();
    }
  }

  void submit(CallPtr work) {
    {
      std::lock_guard<std::mutex> guard(mu_);
      // The caller reserved an admission slot before creating this work.
      queue_[(head_ + queued_) % queue_.size()] = std::move(work);
      ++queued_;
    }
    ready_.notify_one();
  }

 private:
  void run() {
    for (;;) {
      CallPtr work;
      {
        std::unique_lock<std::mutex> lock(mu_);
        ready_.wait(lock, [this] { return stopping_ || queued_ != 0; });
        if (stopping_) return;
        work = std::move(queue_[head_]);
        head_ = (head_ + 1) % queue_.size();
        --queued_;
      }
      run_call(*work);
    }
  }

  std::mutex mu_;
  std::condition_variable ready_;
  std::array<CallPtr, kMaxCalls> queue_{};
  size_t head_ = 0;
  size_t queued_ = 0;
  bool stopping_ = false;
  std::array<std::thread, kWorkerCount> workers_;
};

static Executor* get_executor(napi_env env) {
  try {
    static Executor* const executor = []() -> Executor* {
      auto pool = std::make_unique<Executor>();
      pool->start();
      // Keep this module loaded for the lifetime of the process-wide pool,
      // even if a Worker terminates and dlcloses its addon.
      Dl_info module;
      if (!dladdr(&core_api, &module) ||
          !dlopen(module.dli_fname, RTLD_NOW | RTLD_LOCAL | RTLD_NOLOAD)) {
        return nullptr;
      }
      return pool.release();
    }();
    if (executor) return executor;
  } catch (const std::bad_alloc&) {
    walrusd_throw(env, "walrusd: out of memory starting native executor");
    return nullptr;
  } catch (const std::system_error&) {
    walrusd_throw(env, "walrusd: cannot start native executor workers");
    return nullptr;
  }
  walrusd_throw(env, "walrusd: cannot retain native addon for its executor");
  return nullptr;
}

static napi_value overload_promise(napi_env env) {
  napi_value promise, response;
  napi_deferred deferred;
  if (napi_create_string_utf8(env, kOverloaded, NAPI_AUTO_LENGTH, &response) != napi_ok ||
      napi_create_promise(env, &deferred, &promise) != napi_ok ||
      napi_resolve_deferred(env, deferred, response) != napi_ok) {
    return walrusd_throw(env, "walrusd: native executor is saturated");
  }
  return promise;
}

static napi_value walrusd_call_async(napi_env env, napi_callback_info info,
                                    walrusd_call_t CoreAPI::*operation, const char* resource) {
  size_t argc = 3;
  napi_value args[3];
  if (napi_get_cb_info(env, info, &argc, args, nullptr, nullptr) != napi_ok || argc < 3) {
    return walrusd_throw(env, "walrusd: call requires (handle, request, deadlineMs)");
  }
  int64_t handle, deadline;
  if (napi_get_value_int64(env, args[0], &handle) != napi_ok ||
      napi_get_value_int64(env, args[2], &deadline) != napi_ok) {
    return walrusd_throw(env, "walrusd: handle and deadlineMs must be numbers");
  }
  const auto* api = loaded_core(env);
  if (!api) return nullptr;
  if (!admit_call()) return overload_promise(env);
  CallPtr work(new (std::nothrow) CallWork(api->*operation, api->free, static_cast<uint64_t>(handle), deadline));
  if (!work) {
    active_calls.fetch_sub(1, std::memory_order_relaxed);
    return walrusd_throw(env, "walrusd: out of memory");
  }
  if (!read_utf8(env, args[1], work->request)) return nullptr;
  auto* executor = get_executor(env);
  if (!executor) return nullptr;

  napi_value resource_name;
  if (napi_create_string_utf8(env, resource, NAPI_AUTO_LENGTH, &resource_name) != napi_ok ||
      napi_create_threadsafe_function(env, nullptr, nullptr, resource_name, 0, 2,
                                      nullptr, nullptr, work.get(), call_deliver, &work->tsfn) != napi_ok) {
    return walrusd_throw(env, "walrusd: cannot create threadsafe function");
  }
  // Register after creating the TSFN so this hook runs before Node's
  // own TSFN cleanup (which can free the handle on older Node versions).
  if (napi_add_env_cleanup_hook(env, call_cleanup, work.get()) != napi_ok) {
    work->abort();
    return walrusd_throw(env, "walrusd: cannot register call cleanup");
  }
  work->owners.fetch_add(1, std::memory_order_relaxed);
  napi_value promise;
  if (napi_create_promise(env, &work->deferred, &promise) != napi_ok) {
    if (napi_remove_env_cleanup_hook(env, call_cleanup, work.get()) == napi_ok) {
      call_cleanup(work.get());
    }
    return walrusd_throw(env, "walrusd: cannot create promise");
  }
  executor->submit(std::move(work));
  return promise;
}

static napi_value walrusd_version(napi_env env, napi_callback_info) {
  const auto* api = loaded_core(env);
  if (!api) return nullptr;
  return to_js_string(env, CoreString(api->version(), api->free));
}

static napi_value walrusd_init(napi_env env, napi_callback_info info) {
  size_t argc = 1;
  napi_value args[1];
  if (napi_get_cb_info(env, info, &argc, args, nullptr, nullptr) != napi_ok || argc < 1) {
    return walrusd_throw(env, "walrusd: init requires a config string");
  }
  const auto* api = loaded_core(env);
  if (!api) return nullptr;
  Utf8 req;
  if (!read_utf8(env, args[0], req)) return nullptr;
  uint64_t h = api->init(req.data.get(), req.size);
  if (h == 0) {
    CoreString detail(api->init_error ? api->init_error() : nullptr, api->free);
    if (!detail || !*detail.get()) return walrusd_throw(env, "walrusd: init failed");
    static constexpr char prefix[] = "walrusd: init failed: ";
    const size_t len = std::strlen(detail.get());
    std::unique_ptr<char[]> message(new (std::nothrow) char[sizeof(prefix) + len]);
    if (!message) return walrusd_throw(env, "walrusd: out of memory reporting init failure");
    std::memcpy(message.get(), prefix, sizeof(prefix) - 1);
    std::memcpy(message.get() + sizeof(prefix) - 1, detail.get(), len + 1);
    return walrusd_throw(env, message.get());
  }
  napi_value out;
  if (napi_create_int64(env, static_cast<int64_t>(h), &out) != napi_ok) {
    api->free(api->close(h));
    return walrusd_throw(env, "walrusd: cannot create runtime handle");
  }
  return out;
}

static napi_value walrusd_write(napi_env env, napi_callback_info info) {
  return walrusd_call_async(env, info, &CoreAPI::write, "walrusd_write");
}

static napi_value walrusd_read(napi_env env, napi_callback_info info) {
  return walrusd_call_async(env, info, &CoreAPI::read, "walrusd_read");
}

static napi_value walrusd_read_dsn(napi_env env, napi_callback_info info) {
  return walrusd_call_async(env, info, &CoreAPI::read_dsn, "walrusd_read_dsn");
}

static napi_value walrusd_close(napi_env env, napi_callback_info info) {
  size_t argc = 1;
  napi_value args[1];
  if (napi_get_cb_info(env, info, &argc, args, nullptr, nullptr) != napi_ok || argc < 1) {
    return walrusd_throw(env, "walrusd: close requires a handle");
  }
  const auto* api = loaded_core(env);
  if (!api) return nullptr;
  int64_t handle;
  if (napi_get_value_int64(env, args[0], &handle) != napi_ok) {
    return walrusd_throw(env, "walrusd: handle must be a number");
  }
  return to_js_string(env, CoreString(api->close(static_cast<uint64_t>(handle)), api->free));
}

static napi_value walrusd_load(napi_env env, napi_callback_info info) try {
  size_t argc = 1;
  napi_value args[1];
  if (napi_get_cb_info(env, info, &argc, args, nullptr, nullptr) != napi_ok || argc < 1) {
    return walrusd_throw(env, "walrusd: load requires the shared library path");
  }
  if (!core_api.load(std::memory_order_acquire)) {
    static std::mutex load_mu;
    std::lock_guard<std::mutex> guard(load_mu);
    if (!core_api.load(std::memory_order_relaxed)) {
      Utf8 path;
      if (!read_utf8(env, args[0], path)) return nullptr;
      void* lib = dlopen(path.data.get(), RTLD_NOW | RTLD_LOCAL);
      if (!lib) return walrusd_throw(env, dlerror());
      const CoreAPI api{
        reinterpret_cast<walrusd_call_t>(dlsym(lib, "walrusd_runtime_write")),
        reinterpret_cast<walrusd_call_t>(dlsym(lib, "walrusd_runtime_read")),
        reinterpret_cast<walrusd_call_t>(dlsym(lib, "walrusd_runtime_read_dsn")),
        reinterpret_cast<walrusd_version_t>(dlsym(lib, "walrusd_runtime_version")),
        reinterpret_cast<walrusd_close_t>(dlsym(lib, "walrusd_runtime_close")),
        reinterpret_cast<walrusd_free_t>(dlsym(lib, "walrusd_free")),
        reinterpret_cast<walrusd_init_t>(dlsym(lib, "walrusd_runtime_init")),
        // Optional: older libraries have no init error detail.
        reinterpret_cast<walrusd_version_t>(dlsym(lib, "walrusd_runtime_init_error")),
      };
      if (!api.write || !api.read || !api.read_dsn || !api.version ||
          !api.close || !api.free || !api.init) {
        dlclose(lib);
        return walrusd_throw(env, "walrusd: shared library missing required symbols");
      }
      static const CoreAPI published = api;
      core_api.store(&published, std::memory_order_release);
    }
  }
  napi_value out;
  return napi_get_undefined(env, &out) == napi_ok ? out : nullptr;
} catch (const std::system_error&) {
  return walrusd_throw(env, "walrusd: cannot initialize shared library");
}

static napi_value Init(napi_env env, napi_value exports) {
  napi_value fn;
#define WALRUSD_EXPORT(name, impl)                                                   \
  if (napi_create_function(env, name, NAPI_AUTO_LENGTH, impl, nullptr, &fn) != napi_ok || \
      napi_set_named_property(env, exports, name, fn) != napi_ok) {                  \
    return walrusd_throw(env, "walrusd: cannot create addon exports");                \
  }
  WALRUSD_EXPORT("load", walrusd_load)
  WALRUSD_EXPORT("version", walrusd_version)
  WALRUSD_EXPORT("init", walrusd_init)
  WALRUSD_EXPORT("write", walrusd_write)
  WALRUSD_EXPORT("read", walrusd_read)
  WALRUSD_EXPORT("readDsn", walrusd_read_dsn)
  WALRUSD_EXPORT("close", walrusd_close)
#undef WALRUSD_EXPORT
  return exports;
}

NAPI_MODULE(NODE_GYP_MODULE_NAME, Init)
