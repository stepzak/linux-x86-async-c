#ifndef CO_SPIN_H
#define CO_SPIN_H

/** @file spin.h Architecture-specific pause hint for short lock retry loops. */

#if defined(__i386__) || defined(__x86_64__)
#include <immintrin.h>
#else
#include <stdatomic.h>
#endif

/** Issue a CPU spin hint; this neither yields a fiber nor synchronizes memory. */
static inline void cpu_relax(void) {
#if defined(__i386__) || defined(__x86_64__)
    _mm_pause();
#elif defined(__aarch64__) || (defined(__arm__) && __ARM_ARCH >= 7)
    __asm__ __volatile__("yield");
#else
    atomic_signal_fence(memory_order_seq_cst);
#endif
}


#endif // CO_SPIN_H
