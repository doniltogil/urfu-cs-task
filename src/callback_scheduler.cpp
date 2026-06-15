#include "callback_scheduler.h"
#include <exception>

struct CallbackScheduler::Task {
    TaskId id;
    std::function<void()> callback;
    TimePoint when;
    // Состояние больше не нужно: задача либо присутствует в структурах,
    // либо удалена (отменена/выполнена).
    decltype(tasksByTime_)::iterator mapIt;
};

CallbackScheduler::CallbackScheduler() {
    worker_ = std::thread(&CallbackScheduler::WorkerLoop, this);
}

CallbackScheduler::~CallbackScheduler() {
    stop_.store(true);      // атомарно, без мьютекса
    cv_.notify_one();
    if (worker_.joinable()) {
        worker_.join();
    }
}

CallbackScheduler::TaskId CallbackScheduler::Schedule(
    std::function<void()> callback, TimePoint when)
{
    auto id = nextId_++;
    auto task = std::make_shared<Task>();
    task->id = id;
    task->callback = std::move(callback);
    task->when = when;

    {
        std::lock_guard<std::mutex> lock(mutex_);
        auto it = tasksByTime_.emplace(when, task);
        task->mapIt = it;
        tasksById_.emplace(id, task);
    }
    cv_.notify_one();
    return id;
}

bool CallbackScheduler::Cancel(TaskId id) {
    std::lock_guard<std::mutex> lock(mutex_);
    auto it = tasksById_.find(id);
    if (it == tasksById_.end()) {
        return false;   // задача не найдена (уже выполнена или отменена)
    }
    // Задача ещё в очереди – отменяем
    tasksByTime_.erase(it->second->mapIt);
    tasksById_.erase(it);
    cv_.notify_one();   // на случай, если отменённая задача была ближайшей
    return true;
}

void CallbackScheduler::WorkerLoop() {
    while (!stop_) {
        std::shared_ptr<Task> taskToRun;

        {
            std::unique_lock<std::mutex> lock(mutex_);

            // Ждём, пока не появится задача или не придёт сигнал остановки
            cv_.wait(lock, [this] {
                return stop_.load() || !tasksByTime_.empty();
            });

            if (stop_) {
                break;
            }

            auto firstIt = tasksByTime_.begin();
            auto now = std::chrono::system_clock::now();

            if (firstIt->first > now) {
                // Ждём до наступления времени ближайшей задачи,
                // но просыпаемся также при остановке
                cv_.wait_until(lock, firstIt->first, [this] {
                    return stop_.load();
                });
                continue;
            }

            // Извлекаем задачу и сразу удаляем из структур,
            // чтобы Cancel не мог её найти
            taskToRun = firstIt->second;
            tasksByTime_.erase(firstIt);
            tasksById_.erase(taskToRun->id);
        }

        // Исполняем callback без мьютекса
        try {
            taskToRun->callback();
        } catch (const std::exception&) {
            // Исключение поглощается
        } catch (...) {
            // Любое исключение не убивает поток
        }
    }
}
