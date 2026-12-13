#include "state.h"

#include <cstdlib>
#include <iostream>
#include <latch>
#include <source_location>
#include <thread>

namespace {

using ordered::Job;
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

} // namespace

int main() {
    exact_fill();
    padding_refusal();
    charged_wrap();
    empty_reset();
    slot_reuse();
    publish_empty();
    fail_blocked_claim();
}
