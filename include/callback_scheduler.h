#pragma once

#include <chrono>
#include <cstdint>
#include <functional>
#include <memory>
#include <mutex>
#include <thread>
#include <condition_variable>
#include <atomic>
#include <map>            // для std::multimap
#include <unordered_map>  // для tasksById_

using TimePoint = std::chrono::time_point<std::chrono::system_clock>;

class CallbackScheduler
{
public:
    using TaskId = std::uint64_t;

    CallbackScheduler();
    ~CallbackScheduler();

    CallbackScheduler(const CallbackScheduler&) = delete;
    CallbackScheduler& operator=(const CallbackScheduler&) = delete;

    CallbackScheduler(CallbackScheduler&&) = delete;
    CallbackScheduler& operator=(CallbackScheduler&&) = delete;

    TaskId Schedule(std::function<void()> callback, TimePoint when);
    bool Cancel(TaskId id);

private:
    struct Task;
    void WorkerLoop();

    std::thread worker_;
    std::mutex mutex_;
    std::condition_variable cv_;
    std::atomic<bool> stop_{false};
    std::atomic<TaskId> nextId_{1};

    struct Less {
        bool operator()(const TimePoint& a, const TimePoint& b) const {
            return a < b;
        }
    };

    std::multimap<TimePoint, std::shared_ptr<Task>, Less> tasksByTime_;
    std::unordered_map<TaskId, std::shared_ptr<Task>> tasksById_;
};
