#include "state.h"

#include <algorithm>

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

} // namespace ordered::detail
