#include "state.h"

#include <algorithm>
#include <cstdlib>
#include <iostream>
#include <latch>
#include <source_location>
#include <stdexcept>
#include <thread>

namespace {

using ordered::Byte;
using ordered::Job;
using ordered::View;
using ordered::detail::State;

void check(bool ok, std::source_location where = std::source_location::current()) {
    if (!ok) {
        std::cerr << "Check failed at " << where.file_name() << ':' << where.line() << '\n';
        std::exit(1);
    }
}

void exact_fill() {
    Job jobs[] = {{{}, 6}, {{}, 5}, {{}, 5}};
    State s(jobs, {1, 3, 10});
    std::unique_lock lk(s.m);
    check(s.claim(lk) == 0);
    check(s.slots[0].offset == 0 && s.slots[0].charge == 6);
    check(s.write == 6 && s.held == 6 && s.peak == 6);
    check(!s.plan());
    s.slots[0].used = 6;
    s.retire();
    check(s.write == 0 && s.held == 0 && s.peak == 6);
    check(s.claim(lk) == 1);
    check(s.slots[1].offset == 0 && s.slots[1].charge == 5 && s.write == 5);
    check(s.claim(lk) == 2);
    check(s.slots[2].offset == 5 && s.slots[2].charge == 5);
    check(s.write == 0 && s.held == 10 && s.peak == 10);
    check(!s.plan());
    check(!s.claim(lk));
    check(lk.owns_lock());
}

void padding_refusal() {
    Job jobs[] = {{{}, 1}, {{}, 1}, {{}, 2}};
    State s(jobs, {1, 3, 3});
    std::unique_lock lk(s.m);
    check(s.claim(lk) == 0);
    check(s.claim(lk) == 1);
    s.slots[0].used = 1;
    s.retire();
    check(!s.plan());
    check(s.write == 2 && s.held == 1 && s.peak == 2);
    check(s.issued == 2 && s.retired == 1);
}

void charged_wrap() {
    Job jobs[] = {{{}, 3}, {{}, 1}, {{}, 2}};
    State s(jobs, {1, 3, 5});
    std::unique_lock lk(s.m);
    check(s.claim(lk) == 0);
    check(s.claim(lk) == 1);
    s.slots[0].used = 3;
    s.retire();
    check(s.write == 4 && s.held == 1);
    check(s.claim(lk) == 2);
    check(s.slots[2].offset == 0 && s.slots[2].charge == 3);
    check(s.write == 2 && s.held == 4 && s.peak == 4);
    s.slots[1].used = 1;
    s.retire();
    check(s.held == 3 && s.write == 2);
    s.slots[2].used = 2;
    s.retire();
    check(s.held == 0 && s.write == 0 && s.peak == 4);
}

void empty_reset() {
    Job jobs[] = {{{}, 1}, {{}, 2}};
    State s(jobs, {1, 2, 2});
    std::unique_lock lk(s.m);
    check(s.claim(lk) == 0);
    s.slots[0].used = 1;
    s.retire();
    check(s.write == 0 && s.held == 0);
    check(s.claim(lk) == 1);
    check(s.slots[1].offset == 0 && s.slots[1].charge == 2);
    check(s.write == 0 && s.held == 2 && s.peak == 2);
}

void slot_reuse() {
    Job jobs[] = {{{}, 1}, {{}, 2}};
    State s(jobs, {1, 1, 4});
    std::unique_lock lk(s.m);
    check(s.claim(lk) == 0);
    check(s.held == 1 && !s.plan());
    s.slots[0].used = 0;
    check(!s.plan());
    s.retire();
    check(s.claim(lk) == 1);
    check(!s.slots[0].used && s.slots[0].charge == 2);
    check(s.write == 2 && s.held == 2 && s.peak == 2);
}

void publish_empty() {
    Job jobs[] = {{{}, 3}};
    State s(jobs, {1, 1, 4});
    s.worker([&](auto i, auto, auto output, auto token) {
        check(i == 0 && output.size() == 3 && token == s.stop.get_token());
        return 0;
    });
    check(!s.error && s.slots[0].used == 0);
    check(s.issued == 1 && s.held == 3 && s.retired == 0);
}

void fail_blocked_claim() {
    Job jobs[] = {{{}, 1}, {{}, 1}};
    State s(jobs, {1, 1, 1});
    {
        std::unique_lock lk(s.m);
        check(s.claim(lk) == 0);
    }
    const auto first = std::make_exception_ptr(1);
    std::optional<std::size_t> result;
    std::latch ready(1);
    std::jthread waiter([&] {
        std::unique_lock lk(s.m);
        ready.count_down();
        result = s.claim(lk);
    });
    ready.wait();
    s.fail(first);
    waiter.join();
    check(!result && s.stop.stop_requested());
    check(s.issued == 1 && s.held == 1 && s.retired == 0);
    s.fail(std::make_exception_ptr(2));
    check(s.error == first);
}

std::size_t copy_input(std::size_t, View input, std::span<Byte> output, std::stop_token) {
    check(input.size() <= output.size());
    std::ranges::copy(input, output.begin());
    return input.size();
}

std::size_t run_copy(std::span<const Job> jobs) {
    std::size_t next = 0;
    const auto peak = ordered::run(jobs, {3, 3, 10}, copy_input, [&](auto i, View bytes) {
        check(i == next && i < jobs.size());
        check(std::ranges::equal(bytes, jobs[i].input));
        ++next;
    });
    check(next == jobs.size());
    return peak;
}

void ordered_results() {
    const Byte a[] = {0, 1, 2, 3, 4, 5};
    const Byte b[] = {6, 7, 8, 9, 10};
    const Byte c[] = {11, 12, 13, 14, 15};
    Job jobs[] = {{a, 6}, {b, 5}, {c, 5}};
    const auto peak = run_copy(jobs);
    check(peak >= 6 && peak <= 10);
    Job empty[] = {{{}, 1}};
    check(run_copy(empty) == 1);
}

void run_checks() {
    Job jobs[] = {{{}, 1}, {{}, 2}};
    const ordered::Limits limits{1, 1, 1};
    const auto unexpected = [](auto, View) { check(false); };
    const auto no_work = [](auto, auto, auto, auto) -> std::size_t { std::abort(); };
    check(ordered::run({}, limits, no_work, unexpected) == 0);
    try {
        ordered::run(jobs, limits, no_work, unexpected);
        check(false);
    } catch (const std::invalid_argument&) {
    }

    const auto one = std::span(jobs).first(1);
    try {
        ordered::run(one, limits, [](auto, auto, auto, auto) { return 2; }, unexpected);
        check(false);
    } catch (const std::length_error&) {
    }
    try {
        const auto fail = [](auto, auto, auto, auto) -> std::size_t { throw 1; };
        ordered::run(one, limits, fail, unexpected);
        check(false);
    } catch (int value) {
        check(value == 1);
    }
    try {
        ordered::run(one, limits, copy_input, [](auto, View) { throw 2; });
        check(false);
    } catch (int value) {
        check(value == 2);
    }
}

void active_view(std::size_t slots, std::size_t first, std::size_t second) {
    const Byte a[] = {11, 12, 13};
    const Byte b[] = {21, 22};
    Job jobs[] = {{View(a).first(first), first}, {View(b).first(second), second}};
    State s(jobs, {1, slots, 4});
    std::jthread worker([&] { s.worker(copy_input); });
    std::size_t next = 0;
    s.drain([&](auto i, View bytes) {
        check(i == next && i < 2);
        if (i == 0) {
            check(std::ranges::equal(bytes, jobs[0].input));
            std::lock_guard lk(s.m);
            check(s.retired == 0 && s.issued == 1 && s.held == first);
            check(!s.plan());
            const auto free_slots = s.slots.size() - (s.issued - s.retired);
            const auto free_bytes = s.arena.size() - s.held;
            if (slots == 1) {
                check(free_slots == 0 && free_bytes >= second);
            } else {
                check(free_slots == 1 && free_bytes < second);
            }
        }
        check(std::ranges::equal(bytes, jobs[i].input));
        ++next;
    });
    worker.join();
    check(!s.error && next == 2 && s.retired == 2);
    check(s.held == 0 && s.write == 0);
}

void failure_during_consume() {
    Job jobs[] = {{{}, 1}, {{}, 1}};
    State s(jobs, {1, 2, 2});
    std::latch second_started(1), consuming(1);
    std::jthread worker([&] {
        s.worker([&](auto i, auto, auto output, auto) {
            if (i == 0) {
                output[0] = 42;
                return 1;
            }
            second_started.count_down();
            consuming.wait();
            throw 3;
        });
    });
    second_started.wait();
    s.drain([&](auto i, View bytes) {
        check(i == 0 && bytes.size() == 1 && bytes[0] == 42);
        consuming.count_down();
        worker.join();
        check(s.error && bytes[0] == 42);
    });
    check(s.stop.stop_requested() && s.retired == 0 && s.held == 2);
}

} // namespace

int main() {
    exact_fill();
    padding_refusal();
    charged_wrap();
    empty_reset();
    slot_reuse();
    publish_empty();
    fail_blocked_claim();
    ordered_results();
    run_checks();
    active_view(1, 1, 1);
    active_view(2, 3, 2);
    failure_during_consume();
}
