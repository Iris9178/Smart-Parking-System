// Purpose: host-only WiFiUDP double for discovery tests; never upload to ESP32.
#pragma once
#include "WiFi.h"
struct IPAddressMock { std::string text; String toString() const { return String(text); } };
extern std::deque<std::string> udpPackets;
extern std::string udpRemote;
class WiFiUDP {
  std::string current;
 public:
  uint8_t begin(uint16_t) { return 1; }
  void stop() {}
  int parsePacket() { if (udpPackets.empty()) return 0; current = udpPackets.front(); udpPackets.pop_front(); return (int)current.size(); }
  int read(uint8_t* buffer, size_t n) { size_t k = std::min(n, current.size()); memcpy(buffer, current.data(), k); return (int)k; }
  IPAddressMock remoteIP() { return IPAddressMock{udpRemote}; }
};
