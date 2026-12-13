#include "state.h"

#include <algorithm>
#include <cstdlib>
#include <iostream>
#include <latch>
#include <random>
#include <source_location>
#include <stdexcept>
#include <thread>

using namespace ordered;
using ordered::detail::State;

constexpr unsigned seed = 41027;

void check(bool ok, int batch = -1,
           std::source_location where = std::source_location::current()) {
    if (!ok) {
        if (batch >= 0) {
            std::cerr << "Seed " << seed << ", case " << batch << '\n';
        }
        std::cerr << "Check failed at " << where.file_name() << ':' << where.line() << '\n';
        std::abort();
    }
}

void reset_and_fill(std::span<const Job> jobs, std::size_t slots, std::size_t bytes) {
    State s(jobs, {1, slots, bytes});
    std::unique_lock lk(s.m);
    const auto first = jobs[0].cap, second = jobs[1].cap;
    check(s.claim(lk) == 0);
    check(s.slots[0].offset == 0 && s.slots[0].charge == first);
    check(s.write == first && s.held == first && s.peak == first && !s.plan());
    s.slots[0].used = slots == 1 ? 0 : first;
    check(!s.plan());
    s.retire();
    check(s.write == 0 && s.held == 0 && s.peak == first);
    check(s.claim(lk) == 1);
    const auto& slot = s.slots[1 % slots];
    check(!slot.used && slot.offset == 0 && slot.charge == second);
    check(s.write == second % bytes && s.held == second && s.peak == std::max(first, second));
    if (jobs.size() == 3) {
        check(s.claim(lk) == 2);
        check(s.slots[2].offset == second && s.slots[2].charge == second);
        check(s.write == 0 && s.held == bytes && s.peak == bytes);
    }
    check(!s.plan() && !s.claim(lk) && lk.owns_lock());
}

void wrap(std::size_t first, std::size_t bytes) {
    Job jobs[] = {{{}, first}, {{}, 1}, {{}, 2}};
    State s(jobs, {1, 3, bytes});
    std::unique_lock lk(s.m);
    check(s.claim(lk) == 0);
    check(s.claim(lk) == 1);
    s.slots[0].used = first;
    s.retire();
    check(s.write == first + 1 && s.held == 1 && s.peak == first + 1);
    check(s.issued == 2 && s.retired == 1);
    if (bytes == 3) {
        check(!s.plan());
        return;
    }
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
    const auto first = std::make_exception_ptr(1);
    std::unique_lock lk(s.m);
    check(s.claim(lk) == 0);
    // fail needs m, so it cannot record its error until claim parks.
    std::jthread shutdown([&] { s.fail(first); });
    check(!s.claim(lk) && s.error == first);
    lk.unlock();
    shutdown.join();
    check(s.stop.stop_requested() && s.issued == 1 && s.held == 1 && s.retired == 0);
    s.fail(std::make_exception_ptr(2));
    check(s.error == first);
}

void run_checks(std::span<const Job> jobs) {
    const Limits limits{1, 1, 1};
    const auto unexpected = [](auto, View) { check(false); };
    const auto no_work = [](auto, auto, auto, auto) -> std::size_t { std::abort(); };
    check(run({}, limits, no_work, unexpected) == 0);
    try {
        run(jobs, limits, no_work, unexpected);
        check(false);
    } catch (const std::invalid_argument&) {}
    try {
        run(jobs.first(1), limits, [](auto, auto, auto, auto) { return 2; }, unexpected);
        check(false);
    } catch (const std::length_error&) {}
}

void active_view(std::size_t slots, std::size_t first, std::size_t second) {
    const Byte a[] = {11, 12, 13}, b[] = {21, 22};
    Job jobs[] = {{View(a).first(first), first}, {View(b).first(second), second}};
    State s(jobs, {1, slots, 4});
    const auto copy = [](auto, View input, auto output, auto) {
        check(input.size() == output.size());
        std::ranges::copy(input, output.begin());
        return input.size();
    };
    std::jthread worker([&] { s.worker(copy); });
    std::size_t next = 0;
    s.drain([&](auto i, View bytes) {
        check(i == next && i < 2 && std::ranges::equal(bytes, jobs[i].input));
        if (i == 0) {
            std::lock_guard lk(s.m);
            check(s.retired == 0 && s.issued == 1 && s.held == first);
            check(!s.plan() && s.slots.size() == slots);
            check((s.arena.size() - s.held >= second) == (slots == 1));
            check(std::ranges::equal(bytes, jobs[0].input));
        }
        ++next;
    });
    worker.join();
    check(!s.error && next == 2 && s.retired == 2);
    check(s.held == 0 && s.write == 0);
    std::cout << "Active view holds " << (slots == 1 ? "slot" : "bytes") << " OK\n";
}

struct Gates {
    std::mutex m;
    std::condition_variable_any cv;

    void signal(bool& flag) {
        std::unique_lock lock(m);
        flag = true;
        lock.unlock();
        cv.notify_all();
    }

    bool wait(const bool& flag, std::stop_token token) {
        std::unique_lock lock(m);
        return cv.wait(lock, token, [&] { return flag; });
    }

    void wait_for_stop(bool& ready, std::stop_token token) {
        std::latch stopped(1);
        std::stop_callback hook(token, [&]() noexcept { stopped.count_down(); });
        signal(ready);
        stopped.wait();
    }
};

void reversed_prefix() {
    const std::vector<Job> jobs(5, {{}, 1});
    Gates gates;
    bool started3 = false, started4 = false, release = false;
    const auto transform = [&](auto i, auto, auto out, auto token) {
        check(i < 5 && out.size() == 1);
        out[0] = static_cast<Byte>(i);
        if (i == 2) {
            return 1;
        }
        // With three workers, starting 3 proves 2 published, and 4 proves 1 published.
        if (i >= 3) {
            gates.signal(i == 3 ? started3 : started4);
            return gates.wait(release, token) ? 1 : 0;
        }
        return gates.wait(i == 0 ? started4 : started3, token) ? 1 : 0;
    };
    std::size_t next = 0;
    run(jobs, {3, 5, 5}, transform, [&](auto i, View bytes) {
        if (i == 0) {
            gates.signal(release);
        }
        check(i == next && bytes.size() == 1 && bytes[0] == i);
        ++next;
    });
    check(next == 5);
    std::cout << "Reversed prefix 2,1,0 delivered 0,1,2,3,4 OK\n";
}

enum class Failure { worker, consumer, during_consume, late };

void first_error(Failure first, bool inspect_state = false) {
    const bool during = first == Failure::during_consume;
    const bool worker_first = first != Failure::consumer;
    const bool consume_expected = first != Failure::worker;
    const std::vector<Job> jobs(during ? 2 : 3, {{}, 1});
    Gates gates;
    std::stop_token shared;
    bool peerReady = false, peer_done = false;
    bool worker_exit = false, consumer_exit = false;
    const auto transform = [&](auto i, auto, auto out, auto token) {
        check(i < 2 && out.size() == 1);
        if (i == 0 && consume_expected) {
            out[0] = 42;
            shared = token;
            return 1;
        }
        if (i == 1 && worker_first) {
            if (!gates.wait(peerReady, token)) {
                return 0;
            }
            worker_exit = true;
            throw first;
        }
        gates.wait_for_stop(peerReady, token);
        peer_done = true;
        throw Failure::late;
    };
    const auto consume = [&](auto i, View bytes) {
        check(consume_expected && i == 0 && !consumer_exit);
        check(bytes.size() == 1 && bytes[0] == 42);
        if (first == Failure::consumer) {
            gates.wait(peerReady, {});
            consumer_exit = true;
            throw Failure::consumer;
        }
        // Publishing job 0 also makes its saved token visible to this caller.
        gates.wait_for_stop(peerReady, shared);
        check(bytes[0] == 42);
        consumer_exit = true;
    };
    if (inspect_state) {
        State s(jobs, {1, 2, 2});
        std::jthread worker([&] { s.worker(transform); });
        s.drain(consume);
        worker.join();
        check(s.error && s.stop.stop_requested() && s.retired == 0 && s.held == 2);
    } else {
        try {
            run(jobs, {2, 2, 2}, transform, consume);
            check(false);
        } catch (Failure error) {
            check(error == first);
        }
    }
    check(peer_done == !during);
    check(worker_exit == worker_first && consumer_exit == consume_expected);
}

void compare(std::mt19937& rng, int batch, Limits limits, const std::vector<std::size_t>& caps) {
    std::vector<std::vector<Byte>> inputs(caps.size()), expected(caps.size());
    std::vector<Job> jobs;
    for (std::size_t i = 0; i < caps.size(); ++i) {
        inputs[i].resize(caps[i]);
        std::ranges::generate(inputs[i], std::ref(rng));
        expected[i] = inputs[i];
        std::erase_if(expected[i], [](Byte b) { return b % 2 != 0; });
        jobs.push_back({inputs[i], caps[i]});
    }
    const auto filter = [&](auto i, View input, auto out, auto) {
        check(i < jobs.size() && out.size() == caps[i], batch);
        check(std::ranges::equal(input, inputs[i]), batch);
        auto even = [](Byte b) { return b % 2 == 0; };
        return std::ranges::copy_if(input, out.begin(), even).out - out.begin();
    };
    std::size_t next = 0;
    const auto consume = [&](auto i, View bytes) {
        check(i == next && i < jobs.size(), batch);
        check(std::ranges::equal(bytes, expected[i]), batch);
        ++next;
    };
    try {
        const auto peak = run(jobs, limits, filter, consume);
        check(next == jobs.size() && peak >= caps.front() && peak <= limits.bytes, batch);
        if (batch == 0) {
            std::cout << "[6,5,5] peak=" << peak << " B=" << limits.bytes << '\n';
        }
    } catch (...) {
        check(false, batch);
    }
}

int main() {
    const Job fill[] = {{{}, 6}, {{}, 5}, {{}, 5}};
    const Job reuse[] = {{{}, 1}, {{}, 2}};
    reset_and_fill(fill, 3, 10);
    reset_and_fill(reuse, 2, 2);
    reset_and_fill(reuse, 1, 4);
    wrap(1, 3);
    wrap(3, 5);
    publish_empty();
    fail_blocked_claim();
    run_checks(reuse);
    std::cout << "Ring traces and parked waiter OK\n";
    reversed_prefix();
    active_view(1, 1, 1);
    active_view(2, 3, 2);
    first_error(Failure::worker);
    std::cout << "Worker first error OK\n";
    first_error(Failure::consumer);
    std::cout << "Consumer first error OK\n";
    first_error(Failure::during_consume, true);
    first_error(Failure::during_consume);
    std::cout << "Worker failure during consumption OK\n";

    std::mt19937 rng(seed);
    compare(rng, 0, {3, 3, 10}, {6, 5, 5});
    compare(rng, 1, {2, 3, 5}, {3, 1, 2});
    for (int batch = 2; batch < 100; ++batch) {
        Limits limits{1 + rng() % 5, 1 + rng() % 6, 1 + rng() % 32};
        std::vector<std::size_t> caps(10 + rng() % 40);
        std::ranges::generate(caps, [&] { return 1 + rng() % limits.bytes; });
        caps.front() = limits.bytes;
        compare(rng, batch, limits, caps);
    }
    std::cout << "Serial comparison OK (100 cases, seed " << seed << ")\n";
}
