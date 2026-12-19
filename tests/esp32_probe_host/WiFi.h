// Purpose: host-only Arduino/WiFi mocks for protocol tests; never upload to ESP32.
#pragma once
#include <stdint.h>
#include <stddef.h>
#include <string>
#include <sstream>
#include <vector>
#include <deque>
#include <cstring>
#include <cstdio>
#include <algorithm>
class String {
 public:
  std::string value;
  String():value() {} String(const char* s):value(s?s:"") {} String(const std::string& s):value(s) {}
  String(unsigned long n):value(std::to_string(n)) {} String(unsigned int n):value(std::to_string(n)) {}
  const char* c_str() const{return value.c_str();} size_t length() const{return value.size();}
  char operator[](int i) const{return i>=0&&(size_t)i<value.size()?value[i]:0;}
  String& operator+=(char c){value+=c;return *this;}
  friend String operator+(const String& a,const String& b){return String(a.value+b.value);}
  bool operator==(const String& b) const{return value==b.value;}
  int indexOf(const String& s,int start=0) const{size_t p=value.find(s.value,start);return p==std::string::npos?-1:(int)p;}
  int indexOf(char c,int start=0) const{size_t p=value.find(c,start);return p==std::string::npos?-1:(int)p;}
  String substring(int a,int b)const{return String(value.substr(a,b-a));}
};
inline std::ostream& operator<<(std::ostream& o,const String& s){return o<<s.value;}
extern uint32_t testMillis;
inline uint32_t millis(){return testMillis;}
inline void delay(uint32_t n){testMillis+=n;}
struct SerialMock {
 std::string log;
 void begin(int){}
 template<typename T>void print(const T& value){std::ostringstream o;o<<value;log+=o.str();}
 template<typename T>void println(const T& value){print(value);log+='\n';}
};
extern SerialMock Serial;
const int WIFI_STA=1,WL_CONNECTED=3;
struct WiFiMock{void mode(int){}int status(){return WL_CONNECTED;}void disconnect(){}void begin(const char*,const char*){}String localIP(){return String("192.0.2.2");}};
extern WiFiMock WiFi;
extern bool wireConnected;
extern std::deque<uint8_t> incoming;
void wireWrite(const uint8_t*,size_t);
class WiFiClient {
 public:
 void stop(){wireConnected=false;incoming.clear();}
 void setTimeout(unsigned long){}
 bool connect(const char*,uint16_t){wireConnected=true;return true;}
 bool connected(){return wireConnected;}
 int available(){return incoming.size();}
 int read(){if(incoming.empty())return -1;int n=incoming.front();incoming.pop_front();return n;}
 size_t write(const uint8_t* data,size_t n){wireWrite(data,n);return n;}
};

// GPIO test doubles for the real parking input variant.
const int INPUT_PULLUP=2;
extern int hostPinValues[40];
inline void pinMode(int,int){}
inline int digitalRead(int pin){return hostPinValues[pin];}
