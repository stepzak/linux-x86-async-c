#ifndef CO_UNLIKELY_H
#define CO_UNLIKELY_H

/** @file unlikely.h Compiler branch prediction hint with a portable fallback. */
#ifndef unlikely
/* The expression is evaluated once. Preserve an application's existing macro. */
#if defined(__GNUC__) || defined(__clang__)
#define unlikely(x) __builtin_expect(!!(x), 0)
#else
#define unlikely(x) !!(x)
#endif
#endif

#endif // CO_UNLIKELY_H
