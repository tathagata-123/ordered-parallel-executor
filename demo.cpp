#include "executor.h"

#include <algorithm>
#include <array>
#include <chrono>
#include <cstdint>
#include <iostream>
#include <random>
#include <stdexcept>
#include <vector>

using namespace ordered;
using Clock = std::chrono::steady_clock;
constexpr std::size_t kib = 1024;
constexpr std::size_t cap = 16 * kib;

std::size_t filter(View input, std::span<Byte> output, int rounds) {
    std::size_t used = 0;
    for (Byte byte : input) {
        std::uint32_t x = byte;
        for (int r = 0; r < rounds; ++r) {
            x ^= x << 13;
            x ^= x >> 17;
            x ^= x << 5;
        }
        if ((x & 1) == 0) {
            output[used++] = byte;
        }
    }
    return used;
}

std::uint64_t measure(std::span<const Job> jobs, int rounds, std::size_t bytes,
                      std::uint64_t expected = 0) {
    std::array<double, 5> times;
    std::size_t max_peak = 0;
    const Limits limits{4, 8, bytes};
    const auto transform = [rounds](auto, View input, auto out, auto) {
        return filter(input, out, rounds);
    };
    for (std::size_t trial = 0; trial < times.size(); ++trial) {
        std::size_t count = 0;
        std::uint64_t digest = 14695981039346656037ULL;
        const auto mix = [&](std::uint64_t x) { digest = (digest ^ x) * 1099511628211ULL; };
        const auto consume = [&](std::size_t i, View output) {
            mix(i);
            mix(output.size());
            for (Byte byte : output) {
                mix(byte);
            }
            ++count;
        };

        const auto start = Clock::now();
        std::size_t peak = 0;
        if (bytes == 0) {
            std::vector<Byte> scratch(cap);
            for (std::size_t i = 0; i < jobs.size(); ++i) {
                const auto used = filter(jobs[i].input, scratch, rounds);
                consume(i, View(scratch).first(used));
            }
        } else {
            peak = run(jobs, limits, transform, consume);
        }
        times[trial] = std::chrono::duration<double, std::milli>(Clock::now() - start).count();
        if (bytes == 0 && trial == 0) {
            expected = digest;
        }
        if (count != jobs.size() || digest != expected || peak > bytes) {
            throw std::runtime_error("count, digest or arena bound mismatch");
        }
        max_peak = std::max(max_peak, peak);
    }
    std::ranges::sort(times);
    if (bytes == 0) {
        std::cout << "serial scratch=1 block (" << cap << " bytes)";
    } else {
        std::cout << "parallel P=" << limits.workers << " W=" << limits.slots
                  << " B=" << bytes << " max_peak=" << max_peak;
    }
    std::cout << " median_ms=" << times[times.size() / 2] << " digest=" << expected << '\n';
    return expected;
}

void compare(std::span<const Job> jobs, int rounds, std::size_t tight) {
    std::cout << "rounds=" << rounds << '\n';
    const auto digest = measure(jobs, rounds, 0);
    measure(jobs, rounds, 8 * cap, digest);
    measure(jobs, rounds, tight, digest);
}

int main() {
    std::mt19937 rng(42);
    std::vector<std::array<Byte, cap>> blocks(256);
    constexpr std::size_t sizes[] = {4, 16, 8, 12};
    std::vector<Job> uniform, mixed;
    for (auto& block : blocks) {
        std::ranges::generate(block, [&] { return static_cast<Byte>(rng()); });
        uniform.push_back({block, cap});
        const auto size = sizes[mixed.size() % 4] * kib;
        mixed.push_back({View(block).first(size), size});
    }

    std::cout << "Uniform 16 KiB, tight arena fits one block\n";
    compare(uniform, 1, cap);
    compare(uniform, 32, cap);
    std::cout << "Mixed caps 4/16/8/12 KiB, tight arena 24 KiB\n";
    compare(mixed, 32, 24 * kib);
}
