#ifndef KVS_REPL_PROBE_H
#define KVS_REPL_PROBE_H

#define REPL_CHUNK 4096
enum repl_event_kind { REPL_DATA, REPL_BEGIN, REPL_READY, REPL_ABORT };

#ifndef __BPF__
#include <stdint.h>
void kvs_repl_probe(uint64_t kind, const void *data, unsigned len,
                    unsigned offset, unsigned total);
#endif

struct repl_event {
    unsigned long long kind;
    unsigned int offset, total, len, reserved;
    char data[REPL_CHUNK];
};
#endif
