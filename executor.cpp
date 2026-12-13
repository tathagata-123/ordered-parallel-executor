#include "state.h"

#include <algorithm>
#include <stdexcept>
#include <thread>
#include <vector>

namespace ordered::detail {

State::State(std::span<const Job> input, Limits limits)
    : jobs(input), arena(limits.bytes),
      slots(std::min({limits.slots, arena.size(), jobs.size()})) {}

std::optional<Slot> State::plan() const {
    if (error || issued == jobs.size() || issued - retired == slots.size()) {
        return std::nullopt;
    }

    const auto cap = jobs[issued].cap;
    const auto tail = arena.size() - write;
    const auto gap = cap > tail ? tail : 0;
    const auto free = arena.size() - held;
    if (cap > free || gap > free - cap) {
        return std::nullopt;
    }

    // The wrapping job holds the skipped tail until it retires.
    return Slot{gap ? 0 : write, gap + cap, std::nullopt};
}

std::optional<std::size_t> State::claim(std::unique_lock<std::mutex>& lk) {
    std::optional<Slot> next;
    changed.wait(lk, [&] {
        next = plan();
        return error || issued == jobs.size() || next.has_value();
    });
    if (!next) {
        return std::nullopt;
    }

    const auto i = issued;
    slots[i % slots.size()] = *next;
    held += next->charge;
    peak = std::max(peak, held);
    write = next->offset + jobs[i].cap;
    if (write == arena.size()) {
        write = 0;
    }
    ++issued;
    return i;
}

void State::retire() {
    held -= slots[retired % slots.size()].charge;
    ++retired;
    if (held == 0) {
        write = 0;
    }
}

void State::fail(std::exception_ptr cause) noexcept {
    {
        std::lock_guard lk(m);
        if (error || !cause) {
            return;
        }
        error = cause;
    }
    changed.notify_all();
    stop.request_stop();
}

void State::worker(const Transform& transform) noexcept {
    try {
        for (;;) {
            std::unique_lock lk(m);
            const auto index = claim(lk);
            if (!index) {
                return;
            }
            const auto i = *index;
            const auto slot = i % slots.size();
            const auto offset = slots[slot].offset;
            lk.unlock();

            const auto& job = jobs[i];
            auto output = std::span(arena).subspan(offset, job.cap);
            const auto used = transform(i, job.input, output, stop.get_token());
            if (used > job.cap) {
                throw std::length_error("transform returned more than the job cap");
            }

            lk.lock();
            if (error) {
                return;
            }
            slots[slot].used = used;
            lk.unlock();
            changed.notify_all();
        }
    } catch (...) {
        fail(std::current_exception());
    }
}

void State::drain(const Consume& consume) {
    for (;;) {
        std::unique_lock lk(m);
        changed.wait(lk, [&] {
            return error || retired == jobs.size() ||
                   (retired < issued && slots[retired % slots.size()].used.has_value());
        });
        if (error || retired == jobs.size()) {
            return;
        }

        const auto i = retired;
        const auto& slot = slots[i % slots.size()];
        const auto offset = slot.offset;
        const auto used = *slot.used;
        lk.unlock();

        // The head keeps its slot and byte charge throughout the callback.
        consume(i, View(arena).subspan(offset, used));

        lk.lock();
        if (error) {
            return;
        }
        retire();
        lk.unlock();
        changed.notify_all();
    }
}

} // namespace ordered::detail

namespace ordered {

std::size_t run(std::span<const Job> jobs, Limits limits,
                const Transform& transform, const Consume& consume) {
    if (limits.workers == 0 || limits.slots == 0 || limits.bytes == 0) {
        throw std::invalid_argument("worker, slot and byte limits must be positive");
    }
    if (!transform || !consume) {
        throw std::invalid_argument("both callbacks are required");
    }
    for (const auto& job : jobs) {
        if (job.cap == 0 || job.cap > limits.bytes) {
            throw std::invalid_argument("job cap must be between 1 and the byte limit");
        }
    }
    if (jobs.empty()) {
        return 0;
    }

    detail::State state(jobs, limits);
    std::vector<std::jthread> workers;
    const auto count = std::min(limits.workers, state.slots.size());
    workers.reserve(count);
    try {
        for (std::size_t i = 0; i < count; ++i) {
            workers.emplace_back([&state, &transform] { state.worker(transform); });
        }
        state.drain(consume);
    } catch (...) {
        state.fail(std::current_exception());
    }

    for (auto& worker : workers) {
        worker.join();
    }
    if (state.error) {
        std::rethrow_exception(state.error);
    }
    return state.peak;
}

} // namespace ordered
