#include "kubernetes.hpp"
#include <atomic>
#include <chrono>
#include <iostream>
#include <memory>
#include <thread>
using namespace std::chrono_literals;

static httplib::Client client(const std::string& uri) {
    return httplib::Client(uri);
}
static Json snapshot(const std::string& addr) {
    auto c = client(addr);
    c.set_connection_timeout(2);
    auto r = c.Get("/snapshot");
    if (!r || r->status != 200) throw std::runtime_error("Cannot read node snapshot");
    return Json::parse(r->body);
}

struct LocalNode {
    Cache cache;
    std::thread thread;
    explicit LocalNode(int port) {
        if (!cache.server.bind_to_port("127.0.0.1", port))
            throw std::runtime_error("Local node port unavailable");
        thread = std::thread([this] { cache.server.listen_after_bind(); });
        while (!cache.server.is_running()) std::this_thread::yield();
    }
    ~LocalNode() { cache.server.stop(); thread.join(); }
};

class Coordinator {
    // This small cluster serializes requests and migrations so clients never
    // observe a half-migrated ring. Pending snapshots survive transient RPC errors.
    std::mutex mutex;
    std::unique_ptr<Kubernetes> kube;
    std::map<std::string, std::unique_ptr<LocalNode>> local;
    Hosts active, local_hosts;
    Ring ring;
    bool initialized = false;
    using Images = std::map<std::string, Entries>;
    std::optional<Images> pending;
    Hosts planned;
    std::string discovery_error;
    uint64_t moves = 0, operations = 0, pending_moves = 0;

    void add_local() {
        int ordinal = static_cast<int>(local.size());
        auto id = "cache-"+std::to_string(ordinal);
        int port = 9100 + ordinal;
        local[id] = std::make_unique<LocalNode>(port);
        local_hosts[id] = "http://127.0.0.1:"+std::to_string(port);
    }
    void reconcile(const Hosts& next, const Hosts& present) {
        if (next.empty()) throw std::runtime_error("Waiting for ready cache nodes");
        if (!pending && initialized && next == active) return;
        if (!pending || next != planned) {
            Images sources;
            if (pending) sources = *pending;
            else {
                for (const auto& [id, addr] : present) {
                    // Read surviving owners, including a gracefully terminating pod.
                    if (initialized && (!active.count(id) || active.at(id) != addr)) continue;
                    sources[id] = snapshot(addr).get<Entries>();
                }
                pending_moves = 0;
            }
            Ring target(next);
            Images output;
            for (const auto& [id, addr] : next) output[id] = {};
            for (const auto& [old, entries] : sources)
                for (const auto& entry : entries) {
                    auto owner = target.owner(entry.first);
                    auto& destination = output[owner];
                    destination.push_back(entry);
                    if (destination.size() > capacity) destination.pop_front();
                    if (old != owner) ++pending_moves;
                }
            planned = next;
            pending = std::move(output);
        }
        for (const auto& [id, entries] : *pending) {
            auto c = client(planned.at(id));
            c.set_connection_timeout(2);
            auto r = c.Put("/snapshot", Json(entries).dump(), "application/json");
            if (!r || r->status != 200) throw std::runtime_error("Retrying migration to " + id);
        }
        active = next;
        ring = Ring(active);
        initialized = true;
        moves += pending_moves;
        pending.reset();
    }
    void refresh_local() {
        Hosts present = active;
        present.insert(local_hosts.begin(), local_hosts.end());
        reconcile(local_hosts, present);
        for (auto it = local.begin(); it != local.end();) {
            if (!active.count(it->first)) it = local.erase(it);
            else ++it;
        }
        discovery_error.clear();
    }
    void available() const {
        if (!initialized || pending || !discovery_error.empty())
            throw std::runtime_error(discovery_error.empty() ? "Cluster is reconciling" : discovery_error);
    }
public:
    httplib::Server server;
    std::atomic<bool> stopping{false};
    explicit Coordinator(bool in_cluster) {
        if (in_cluster) kube = std::make_unique<Kubernetes>();
        else { for (int i = 0; i < 3; ++i) add_local(); refresh_local(); }
        setup(server);
        if (!server.set_mount_point("/", "web")) throw std::runtime_error("Missing web directory");
        server.Get("/health", [](const auto&, auto& r) { reply(r, true); });
        server.Get("/api/cluster", [this](const auto&, auto& r) {
            std::lock_guard lock(mutex);
            available();
            Json nodes = Json::array();
            for (const auto& [id, addr] : active) {
                Json keys = Json::array();
                for (const auto& pair : snapshot(addr)) keys.push_back(pair.at(0));
                nodes.push_back({{"name", id}, {"keys", keys}});
            }
            reply(r, {{"nodes", nodes}, {"capacity", capacity}, {"moved", moves},
                      {"mode", kube ? "Kubernetes" : "Local"}, {"maxNodes", max_nodes}});
        });
        server.Post("/api/item", [this](const auto& req, auto& r) {
            Json data = Json::parse(req.body, nullptr, false);
            if (!data.is_object() || !data.contains("op") || !data["op"].is_string() ||
                !data.contains("key") || !data["key"].is_string())
                return reply(r, {{"error","Expected an operation and a text key"}}, 400);
            auto op = data["op"].get<std::string>(), key = data["key"].get<std::string>();
            if ((op != "put" && op != "get" && op != "delete") || key.empty() || key.size() > 128 ||
                (op == "put" && (!data.contains("value") || !data["value"].is_string() ||
                 data["value"].get_ref<const std::string&>().size() > 4096)))
                return reply(r, {{"error","Use get, put or delete, a 1–128 byte key and a value up to 4096 bytes"}}, 400);
            std::lock_guard lock(mutex);
            available();
            auto id = ring.owner(key);
            auto c = client(active.at(id));
            c.set_connection_timeout(2);
            auto result = c.Post("/item", data.dump(), "application/json");
            if (!result) throw std::runtime_error("Node unavailable: "+id);
            ++operations;
            auto body = Json::parse(result->body);
            body["node"] = id;
            reply(r, body, result->status);
        });
        server.Post(R"(/api/nodes/(add|remove))", [this](const auto& req, auto& r) {
            std::lock_guard lock(mutex);
            available();
            int delta = req.matches[1] == "add" ? 1 : -1;
            int count = static_cast<int>(active.size()) + delta;
            if (count < 1 || count > max_nodes)
                return reply(r, {{"error","Cluster size must be between 1 and 6"}}, 409);
            if (kube) kube->scale(delta, static_cast<int>(active.size()));
            else {
                if (delta > 0) add_local();
                else local_hosts.erase(std::prev(local_hosts.end()));
                refresh_local();
            }
            reply(r, {{"requested", count}}, kube ? 202 : 200);
        });
        server.Get("/metrics", [this](const auto&, auto& r) {
            std::lock_guard lock(mutex);
            r.set_content("ring_cache_nodes "+std::to_string(active.size())+
                "\nring_cache_operations_total "+std::to_string(operations)+
                "\nring_cache_keys_moved_total "+std::to_string(moves)+"\n", "text/plain; version=0.0.4");
        });
        server.Get(R"(/internal/drained/(cache-[0-9]+))", [this](const auto& req, auto& r) {
            std::lock_guard lock(mutex);
            bool drained = initialized && !pending && discovery_error.empty() &&
                           !active.count(req.matches[1].str());
            reply(r, drained, drained ? 200 : 409);
        });
    }
    void watch() {
        while (!stopping) {
            try {
                if (kube) {
                    kube->watch_pods(stopping, [this](const Kubernetes::Pods& pods) {
                        std::lock_guard lock(mutex);
                        if (pods.ready.empty()) {
                            discovery_error = "Waiting for ready cache nodes";
                            return;
                        }
                        // Keep the terminating pod available as a snapshot source.
                        reconcile(pods.ready, pods.present);
                        discovery_error.clear();
                    });
                    return;
                }
                {
                    std::lock_guard lock(mutex);
                    refresh_local();
                }
            } catch (const std::exception& e) {
                std::lock_guard lock(mutex);
                if (discovery_error != e.what()) std::cerr << e.what() << '\n';
                discovery_error = e.what();
            }
            std::this_thread::sleep_for(1s);
        }
    }
};

int main(int argc, char** argv) {
    try {
        std::string mode = argc > 1 ? argv[1] : "local";
        if (mode == "node") {
            Cache node;
            return node.server.listen("0.0.0.0", 8081) ? 0 : 1;
        }
        if (mode != "local" && mode != "coordinator") throw std::runtime_error("Use local, coordinator or node");
        curl_global_init(CURL_GLOBAL_DEFAULT);
        Coordinator coordinator(mode == "coordinator");
        std::thread watcher([&] { coordinator.watch(); });
        bool ok = coordinator.server.listen("0.0.0.0", 8080);
        coordinator.stopping = true;
        watcher.join();
        return ok ? 0 : 1;
    } catch (const std::exception& e) { std::cerr << e.what() << '\n'; return 1; }
}
