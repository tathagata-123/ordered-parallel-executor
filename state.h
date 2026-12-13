#ifndef ORDERED_STATE_H
#define ORDERED_STATE_H

#include "executor.h"

#include <condition_variable>
#include <exception>
#include <mutex>
#include <optional>
#include <stop_token>
#include <vector>

namespace ordered::detail {

struct Slot {
    std::size_t offset, charge;
    std::optional<std::size_t> used;
};

struct State {
    std::span<const Job> jobs;
    std::vector<Byte> arena;
    std::vector<Slot> slots;
    std::size_t write = 0, held = 0, peak = 0;
    std::size_t issued = 0, retired = 0;
    std::mutex m;
    std::condition_variable changed;
    std::exception_ptr error;
    std::stop_source stop;

    State(std::span<const Job> input, Limits limits);

    // Hold m for all transitions. After claim, copy the offset before unlocking.
    std::optional<Slot> plan() const;
    std::optional<std::size_t> claim(std::unique_lock<std::mutex>& lk);
    void retire();

    void fail(std::exception_ptr cause) noexcept;
    void worker(const Transform& transform) noexcept;
    void drain(const Consume& consume);
};

} // namespace ordered::detail

#endif
