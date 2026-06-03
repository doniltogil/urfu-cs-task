#include "callback_scheduler.h"

#include <exception>

struct CallbackScheduler::Task {
    TaskId id;
    std::function<void()> callback;
    TimePoint when;
    enum State { Pending, Executing, Done, Cancelled };
    State state = Pending;
    // Итератор в multimap для быстрого удаления
    decltype(tasksByTime_)::iterator mapIt;
};

CallbackScheduler::CallbackScheduler() {
    worker_ = std::thread(&CallbackScheduler::WorkerLoop, this);
}

CallbackScheduler::~CallbackScheduler() {
    {
        std::lock_guard<std::mutex> lock(mutex_);
        stop_ = true;
    }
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
    task->state = Task::Pending;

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
        return false;
    }
    auto& task = it->second;
    if (task->state == Task::Pending) {
        task->state = Task::Cancelled;
        tasksByTime_.erase(task->mapIt);
        tasksById_.erase(it);
        cv_.notify_one(); // на случай, если отменённая задача была ближайшей
        return true;
    }
    // Задача уже выполняется или завершена – отменить нельзя
    return false;
}

void CallbackScheduler::WorkerLoop() {
    while (true) {
        std::shared_ptr<Task> taskToRun;

        {
            std::unique_lock<std::mutex> lock(mutex_);

            // Ожидаем появления работы или сигнала остановки
            while (!stop_ && tasksByTime_.empty()) {
                cv_.wait(lock);
            }
            if (stop_) {
                break;
            }

            auto firstIt = tasksByTime_.begin();
            auto now = std::chrono::system_clock::now();

            if (firstIt->first > now) {
                // Ждём до времени ближайшей задачи
                cv_.wait_until(lock, firstIt->first);
                continue;
            }

            // Извлекаем задачу, время которой наступило
            taskToRun = firstIt->second;
            tasksByTime_.erase(firstIt);

            if (taskToRun->state != Task::Pending) {
                // Задача была отменена или уже выполняется
                taskToRun.reset();
                continue;
            }

            taskToRun->state = Task::Executing;
        }

        // Выполняем колбек без удержания мьютекса
        try {
            taskToRun->callback();
        } catch (const std::exception&) {
            // Логирование ошибки можно добавить здесь
        } catch (...) {
            // Гарантируем, что исключение не убьёт поток
        }

        {
            std::lock_guard<std::mutex> lock(mutex_);
            taskToRun->state = Task::Done;
            tasksById_.erase(taskToRun->id);
        }
    }
}
