#pragma once
#include "cache.hpp"
#include <curl/curl.h>
#include <atomic>
#include <fstream>
#include <functional>
#include <memory>
#include <sstream>

inline std::string read_file(const std::string& path) {
    std::ifstream in(path);
    if (!in) throw std::runtime_error("Cannot read " + path);
    std::ostringstream out;
    out << in.rdbuf();
    return out.str();
}

class Kubernetes {
    const std::string dir = "/var/run/secrets/kubernetes.io/serviceaccount/";
    std::string ns;
    static size_t append(char* data, size_t size, size_t n, void* out) {
        static_cast<std::string*>(out)->append(data, size*n);
        return size*n;
    }
    void request(const std::string& path, curl_write_callback write, void* output,
                 const std::string& method = "GET", const std::string& body = "",
                 const std::atomic<bool>* stopping = nullptr) {
        std::string url = "https://kubernetes.default.svc" + path;
        auto auth = "Authorization: Bearer " + read_file(dir+"token");
        auto ca = dir+"ca.crt";
        std::unique_ptr<CURL, decltype(&curl_easy_cleanup)> handle(curl_easy_init(), curl_easy_cleanup);
        auto* c = handle.get();
        if (!c) throw std::runtime_error("Cannot initialize Kubernetes client");
        auto* headers = curl_slist_append(nullptr, auth.c_str());
        headers = curl_slist_append(headers, "Content-Type: application/json");
        std::unique_ptr<curl_slist, decltype(&curl_slist_free_all)> owned_headers(headers, curl_slist_free_all);
        curl_easy_setopt(c, CURLOPT_URL, url.c_str());
        curl_easy_setopt(c, CURLOPT_CAINFO, ca.c_str());
        curl_easy_setopt(c, CURLOPT_HTTPHEADER, headers);
        curl_easy_setopt(c, CURLOPT_CONNECTTIMEOUT, 5L);
        curl_easy_setopt(c, CURLOPT_TIMEOUT, stopping ? 65L : 5L);
        curl_easy_setopt(c, CURLOPT_NOSIGNAL, 1L);
        curl_easy_setopt(c, CURLOPT_FAILONERROR, 1L);
        curl_easy_setopt(c, CURLOPT_WRITEFUNCTION, write);
        curl_easy_setopt(c, CURLOPT_WRITEDATA, output);
        if (stopping) {
            curl_easy_setopt(c, CURLOPT_NOPROGRESS, 0L);
            curl_easy_setopt(c, CURLOPT_XFERINFOFUNCTION,
                +[](void* data, curl_off_t, curl_off_t, curl_off_t, curl_off_t) -> int {
                    return static_cast<const std::atomic<bool>*>(data)->load();
                });
            curl_easy_setopt(c, CURLOPT_XFERINFODATA, stopping);
        }
        if (method != "GET") {
            curl_easy_setopt(c, CURLOPT_CUSTOMREQUEST, method.c_str());
            curl_easy_setopt(c, CURLOPT_POSTFIELDS, body.c_str());
        }
        auto rc = curl_easy_perform(c);
        long code = 0;
        curl_easy_getinfo(c, CURLINFO_RESPONSE_CODE, &code);
        if (stopping && stopping->load()) return;
        if (rc != CURLE_OK || code / 100 != 2)
            throw std::runtime_error("Kubernetes API request failed (HTTP " + std::to_string(code) +
                                     "): " + curl_easy_strerror(rc));
    }
    Json api(const std::string& path, const std::string& method = "GET",
             const Json& payload = nullptr) {
        std::string result;
        request(path, append, &result, method, payload.dump());
        return Json::parse(result);
    }
    std::string pods_path() const {
        return "/api/v1/namespaces/"+ns+"/pods?labelSelector=app%3Dring-cache-node";
    }
    std::string scale_path() const {
        return "/apis/apps/v1/namespaces/"+ns+"/statefulsets/cache/scale";
    }
public:
    Kubernetes() : ns(read_file(dir+"namespace")) {}
    struct Pods { Hosts ready, present; };
    using PodUpdate = std::function<void(const Pods&)>;
private:
    static void update_pod(Pods& pods, const Json& pod, bool deleted = false) {
        const auto& meta = pod.at("metadata");
        std::string id = meta.at("name");
        pods.ready.erase(id);
        pods.present.erase(id);
        if (deleted) return;
        const auto& status = pod.at("status");
        auto ip = status.value("podIP", "");
        if (ip.empty() || status.value("phase", "") != "Running") return;
        pods.present[id] = "http://" + (ip.find(':') == std::string::npos ? ip : "["+ip+"]") + ":8081";
        for (const auto& condition : status.value("conditions", Json::array())) {
            if (!meta.contains("deletionTimestamp") && condition.at("type") == "Ready" &&
                condition.at("status") == "True") pods.ready[id] = pods.present.at(id);
        }
    }
    struct Watch {
        Pods pods;
        std::string version, buffer;
        const PodUpdate& update;
        std::exception_ptr error;

        void event(const Json& event) {
            const auto& type = event.at("type");
            const auto& pod = event.at("object");
            if (type == "ERROR")
                throw std::runtime_error("Kubernetes pod watch: " + pod.value("message", "stream error"));
            if (type != "BOOKMARK") {
                update_pod(pods, pod, type == "DELETED");
                update(pods);
            }
            version = pod.at("metadata").at("resourceVersion").get<std::string>();
        }
        static size_t receive(char* data, size_t size, size_t count, void* output) noexcept {
            auto& watch = *static_cast<Watch*>(output);
            try {
                watch.buffer.append(data, size * count);
                size_t start = 0;
                for (size_t end; (end = watch.buffer.find('\n', start)) != std::string::npos; ) {
                    if (end > start)
                        watch.event(Json::parse(watch.buffer.begin() + start, watch.buffer.begin() + end));
                    start = end + 1;
                }
                watch.buffer.erase(0, start);
                return size * count;
            } catch (...) {
                watch.error = std::current_exception();
                return 0;
            }
        }
    };
public:
    void watch_pods(const std::atomic<bool>& stopping, const PodUpdate& update) {
        auto list = api(pods_path());
        Watch watch{{}, list.at("metadata").at("resourceVersion").get<std::string>(), {}, update, {}};
        for (const auto& pod : list.at("items")) update_pod(watch.pods, pod);
        update(watch.pods);
        while (!stopping) {
            watch.buffer.clear();
            try {
                request(pods_path() + "&watch=true&allowWatchBookmarks=true&timeoutSeconds=60&resourceVersion=" +
                        watch.version, Watch::receive, &watch, "GET", "", &stopping);
            } catch (...) {
                if (watch.error) std::rethrow_exception(watch.error);
                throw;
            }
        }
    }
    int scale(int delta, int active) {
        auto scale = api(scale_path());
        int count = scale.at("spec").at("replicas");
        if (count != active) throw std::runtime_error("A scaling operation is already in progress");
        int next = count + delta;
        if (next < 1 || next > max_nodes) throw std::runtime_error("Choose between 1 and 6 nodes");
        scale["spec"]["replicas"] = next;
        api(scale_path(), "PUT", scale);
        return next;
    }
};
