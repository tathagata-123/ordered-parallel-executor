#ifndef ORDERED_EXECUTOR_H
#define ORDERED_EXECUTOR_H

#include <cstddef>
#include <functional>
#include <span>
#include <stop_token>

namespace ordered {

using Byte = unsigned char;
using View = std::span<const Byte>;

struct Job {
    View input;
    std::size_t cap;
};

struct Limits {
    std::size_t workers, slots, bytes;
};

// Transform may run concurrently. It receives the input index, immutable input,
// cap writable bytes and a shared stop token. Return the initialized prefix
// length, at most cap.
using Transform = std::function<std::size_t(
    std::size_t, View, std::span<Byte>, std::stop_token)>;

// Consume receives the index and only the initialized prefix, in input order.
using Consume = std::function<void(std::size_t, View)>;

// Synchronous. Returns peak charged bytes including wrap padding.
// The caller owns jobs, inputs and callbacks until return or throw.
// Job descriptors and input bytes must stay unchanged. Neither callback may
// depend on future admissions or let a view escape, even through an exception.
std::size_t run(std::span<const Job> jobs, Limits limits,
                const Transform& transform, const Consume& consume);

} // namespace ordered

#endif
