#pragma once
#include <httplib.h>
#include <nlohmann/json.hpp>
#include <list>
#include <map>
#include <mutex>
#include <optional>
#include <unordered_map>

using Json = nlohmann::json;
using Entries = std::list<std::pair<std::string, std::string>>;
constexpr size_t capacity = 128;
constexpr int max_nodes = 6;

inline void reply(httplib::Response& res, const Json& body, int code = 200) {
    res.status = code;
    res.set_content(body.dump(), "application/json");
}
inline void setup(httplib::Server& server) {
    server.new_task_queue = [] { return new httplib::ThreadPool(4); };
    server.set_payload_max_length(4 * 1024 * 1024);
    server.set_exception_handler([](const auto&, auto& res, std::exception_ptr e) {
        try { std::rethrow_exception(e); }
        catch (const std::exception& ex) { reply(res, {{"error", ex.what()}}, 503); }
    });
}

// Front is oldest. Snapshot order preserves recency on restore.
class Cache {
    Entries items;
    std::unordered_map<std::string, Entries::iterator> index;
    std::mutex mutex;
    void put(const std::string& key, const std::string& value) {
        auto it = index.find(key);
        if (it != index.end()) items.erase(it->second);
        items.emplace_back(key, value);
        index[key] = std::prev(items.end());
        if (items.size() > capacity) {
            index.erase(items.front().first);
            items.pop_front();
        }
    }
public:
    httplib::Server server;
    Cache() {
        setup(server);
        server.Get("/health", [](const auto&, auto& r) { reply(r, true); });
        server.Get("/snapshot", [this](const auto&, auto& r) {
            std::lock_guard lock(mutex);
            reply(r, items);
        });
        server.Put("/snapshot", [this](const auto& req, auto& r) {
            auto entries = Json::parse(req.body).template get<Entries>();
            std::lock_guard lock(mutex);
            index.clear();
            items.clear();
            for (const auto& [key, value] : entries) put(key, value);
            reply(r, true);
        });
        server.Post("/item", [this](const auto& req, auto& r) {
            Json data = Json::parse(req.body);
            auto key = data.at("key").get<std::string>();
            std::lock_guard lock(mutex);
            if (data.at("op") == "put") {
                put(key, data.at("value").get<std::string>());
                return reply(r, {{"stored", true}});
            }
            auto it = index.find(key);
            if (it == index.end()) return reply(r, {{"error", "Key not found"}}, 404);
            if (data.at("op") == "get") {
                items.splice(items.end(), items, it->second);
                return reply(r, {{"value", it->second->second}});
            }
            items.erase(it->second);
            index.erase(it);
            reply(r, {{"deleted", true}});
        });
    }
};

using Hosts = std::map<std::string, std::string>;
class Ring {
    std::map<uint64_t, std::string> points;
    static uint64_t hash(const std::string& s) {
        uint64_t h = 14695981039346656037ULL;
        for (unsigned char c : s) h = (h ^ c) * 1099511628211ULL;
        h ^= h >> 33;
        h *= 0xff51afd7ed558ccdULL;
        return h ^ (h >> 33);
    }
public:
    explicit Ring(const Hosts& hosts = {}) {
        for (const auto& [id, addr] : hosts)
            for (int i = 0; i < 128; ++i)
                points[hash(id + "/" + std::to_string(i))] = id;
    }
    std::string owner(const std::string& key) const {
        if (points.empty()) throw std::runtime_error("Waiting for ready cache nodes");
        auto it = points.lower_bound(hash(key));
        return (it == points.end() ? points.begin() : it)->second;
    }
};
