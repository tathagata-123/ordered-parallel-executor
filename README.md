# Ordered parallel byte filtering

Workers transform blocks concurrently. The calling thread consumes their outputs
in input order. Run the tests first to see skew and failure, then compare the same
filter with a serial loop.

## Run from the repository root

Use Bash, a C++20 toolchain and GNU Coreutils. On macOS, GNU timeout may be
installed as `gtimeout`. Keep the same shell for the startup check below.

```bash
set -eu
d=$(mktemp -d)
cxx=${CXX:-g++}
flags="-std=c++20 -pthread -Wall -Wextra -Wpedantic -Wshadow"
watchdog=$(command -v timeout || command -v gtimeout)
$cxx $flags -O2 -g executor.cpp tests.cpp -o "$d/tests"
"$watchdog" 30s "$d/tests"
$cxx $flags -O3 -DNDEBUG executor.cpp demo.cpp -o "$d/demo"
"$watchdog" 120s "$d/demo"
for kind in address thread; do
  if $cxx $flags -O1 -g -fno-omit-frame-pointer -fsanitize=$kind \
      executor.cpp tests.cpp -o "$d/$kind"; then
    "$watchdog" 120s "$d/$kind" || echo "$kind run failed ($?)"
  else
    echo "$kind build failed"
  fi
done
for f in executor.h state.h executor.cpp tests.cpp demo.cpp; do
  if test -f "$f"; then awk 'END {print FILENAME, NR+0}' "$f"; fi
done
git diff --check
git status --short
```

Read both sanitizer logs. The loop continues after a failed build or run.

## What the tests show

- **Reversed prefix** forces publication in order 2, 1, 0. With three workers,
  starting job 3 proves 2 published and releases 1. Starting 4 then releases 0.
  The sink checks indices and bytes in order 0 through 4.
- **Active view holds slot** blocks the next claim with bytes to spare.
  **Active view holds bytes** blocks it with a slot to spare. Both inspect
  the live head inside the callback.
- **Worker failure during consumption** forces a worker to throw while the
  caller holds byte 42. The caller checks it again after stop. The internal
  case checks frozen storage and the public case checks rethrow.
- **Worker first error** and **Consumer first error** check that stop wakes a
  peer and the caller catches the original error. The peer sets its marker just
  before throwing. The partial-launch check below records thread exit.
- **Ring traces and parked waiter** covers wrap, reset, empty publication and
  waking a blocked claim on error. **Serial comparison** checks complete output
  bytes, order, count and peak across 100 cases including `[6,5,5]`.

## Contract and progress

`ordered::run(jobs, Limits{workers, slots, bytes}, transform, consume)` is
synchronous. All limits must be positive and both callbacks are required.
Each `Job{input, cap}` has a read-only byte span and a maximum output length
in `[1, B]`. Keep jobs, inputs and callbacks alive until `run` returns or
throws. Job descriptors and input bytes must stay unchanged throughout the
call. The executor reads caps again after validation. No callback may retain
a view, even in an exception, or depend on future admissions.

- Concurrent `transform(index, input, output, stop_token)` calls each own a
  disjoint cap-sized span. Return the initialized prefix length. Exceeding
  the cap on return raises `std::length_error`.
- The caller runs `consume(index, prefix)` once per job on success. The head
  keeps its slot and full charge through callback return, even for empty output.
- The return value is peak charged bytes (zero for no jobs). `B = bytes`
  bounds the fixed output arena alone. RSS also includes inputs, descriptors,
  slots, thread stacks, callback storage and allocator overhead.
  With N jobs, `W = min(slots, B, N)` bounds issued minus retired and
  `P = min(workers, W)` bounds workers.

With caps `[6,5,5]` and B = 10, letting the two later jobs reserve first
would fill the arena. Neither can retire before the six-byte head, which
cannot start. Claiming only the next index prevents this cycle. A slow head
can still fill the window and leave workers idle.

One mutex guards all scheduling state. Only indices in `[retired, issued)`
are live, each in slot `i % W`. Publication changes an absent length to a
present one, including zero. A wrapping job pays for the skipped tail until
retirement. When the arena empties the write offset resets to zero, so even
a job of size B fits. Workers and caller use predicate waits on `changed`.
Callbacks, `notify_all`, stop requests and joins run outside the lock.

The first exception recorded under the mutex freezes outstanding storage
and closes claims and consumer admissions. Already admitted callbacks may
still run and their side effects persist. The executor wakes waiters, requests
shared stop, joins every started worker and rethrows. Stop is cooperative.
A callback that never returns can delay shutdown indefinitely. Launch failure
uses the same cleanup, before the caller starts consuming.

## Reproduce a partial launch

Inject a throw immediately before the second `workers.emplace_back` in a
temporary copy. The first worker signals entry and waits for shared stop.
Its thread-local destructor records thread exit. Run in the shell above.

```bash
(
  p=$(mktemp -d)
  trap 'rm -rf "$p"' EXIT
  cp executor.h state.h executor.cpp "$p/"
  cd "$p"
  awk '
    NR == 1 { print "#include <latch>\nextern std::latch entered;" }
    /workers.emplace_back/ {
      print "            if (i == 1) {"
      print "                entered.wait();"
      print "                throw std::runtime_error(\"launch failed at worker 1\");"
      print "            }"
    }
    { print }
  ' executor.cpp > injected.cpp
  cat > startup.cpp <<'CPP'
#include "executor.h"
#include <iostream>
#include <latch>
#include <stdexcept>
#include <string_view>

std::latch entered(1);
bool exited = false;
struct Exit {
    ~Exit() { exited = true; }
};

int main() {
    ordered::Job jobs[] = {{{}, 1}, {{}, 1}};
    int consumed = 0;
    auto transform = [](auto, auto, auto, std::stop_token token) {
        thread_local Exit mark;
        std::latch stopped(1);
        std::stop_callback wake(token, [&]() noexcept { stopped.count_down(); });
        entered.count_down();
        stopped.wait();
        return 0;
    };
    try {
        ordered::run(jobs, {2, 2, 2}, transform, [&](auto, auto) { ++consumed; });
    } catch (const std::runtime_error& error) {
        std::cout << error.what() << " consumed=" << consumed
                  << " exited=" << exited << '\n';
        const bool injected = std::string_view(error.what()) == "launch failed at worker 1";
        return injected && consumed == 0 && exited ? 0 : 1;
    }
    return 1;
}
CPP
  $cxx $flags -O2 -g injected.cpp startup.cpp -o startup
  "$watchdog" 30s ./startup
)
```

## Reading the benchmark

The demo seeds `std::mt19937` with 42 and generates 256 blocks of 16 KiB.
Each byte starts as a 32-bit unsigned value. Each round XORs in successive
shifts left 13, right 17 and left 5. Keep the original byte if the low bit
ends up zero. Each cap equals its input length.

| Input | Rounds | Parallel arenas (P = 4, W = 8) |
| --- | --- | --- |
| Uniform 16 KiB | 1 and 32 | 128 KiB and 16 KiB (one block) |
| Prefixes repeating 4, 16, 8, 12 KiB | 32 | 128 KiB and 24 KiB (variable occupancy) |

Each row of output reports the median of five `steady_clock` trials. Serial
allocates one 16 KiB scratch block per trial. Parallel includes setup, arena
allocation, launch, callbacks and joins. Both time the ordered sink and exclude
input generation and printing. Parallel B and maximum observed peak are in bytes.

Each trial starts a fresh 64-bit rolling digest over indices, lengths and bytes.
Count, digest against serial and peak bounds are checked even with `-DNDEBUG`.
The digest can collide. Use the tests for full comparisons. Compare only within
one workload. Launch costs, contention, serial consumption and machine load can
make serial faster. These timings do not establish scalability.
