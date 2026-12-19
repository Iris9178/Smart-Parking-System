// Purpose: deterministic random bytes for host-only protocol tests.
#pragma once
#include <stdint.h>
inline uint32_t esp_random(){return 0x12345678;}
