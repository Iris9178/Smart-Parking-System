/* 主要功能：10路真实车位检测、300ms去抖、5秒全量上报、断线重连。
 * Mind+上传模式/Arduino C/手动编辑；串口115200。默认低电平占用。
 * 扩展板：LY-AS-ESP32 V1.0；按数字GPIO接口接线。
 * A1-A5=GPIO13/14/26/17/5，B1-B5=GPIO18/25/16/27/23。
 * 配置位置CONFIG_BEGIN；G=GND，V=3.3V，S=信号。 */
#define PARKING_OCCUPANCY 1
/*
 * 程序：ESP32-S WiFi / MQTT 最小通信测试（Mind+ 上传模式，Arduino C）
 * 功能：共享WiFi/MQTT通信；默认联网测试，PARKING_OCCUPANCY启用10路真实车位采集。
 * 板型：模板中的通用ESP32；适用于经典ESP32-S/ESP-32S。串口：115200。
 * 使用：在Mind+“手动编辑”页核对下方CONFIG，连接板子后上传。
 * 无外部MQTT/JSON库依赖，仅使用ESP32 Arduino核心的WiFi；不读取车位传感器。
 * 主题：siot/parking_spaces发送parking_probe；siot/parking_command接收确认。
 * 串口：上电输出BOOT；每2秒输出APP alive与配置/WiFi/MQTT状态，即使配置为空也持续输出。
 * 成功：联网版Controller confirmed；车位版Parking snapshot sent，JSON中true=占用、false=空闲。
 * 自动发现：MQTT_HOST可留空；连不上时监听UDP 18830的管理端信标，按信标来源IP自动改连。
 * 凭据仅在私密导出注入；源文件不包含真实热点或MQTT密码。
 */
#include <WiFi.h>
#include <WiFiUdp.h>
#include <esp_system.h>
#include <stdint.h>
#include <string.h>

// CONFIG_BEGIN
const char* WIFI_SSID = "";
const char* WIFI_PASSWORD = "";
const char* MQTT_HOST = "10.199.39.109";
const char* MQTT_USER = "siot";
const char* MQTT_PASSWORD = "";
const uint16_t MQTT_PORT = 1883;
// CONFIG_END

const char* STATE_TOPIC = "siot/parking_spaces";
const char* COMMAND_TOPIC = "siot/parking_command";
WiFiClient mqttSocket;
const uint16_t DISCOVERY_PORT = 18830;  // UDP beacon broadcast by the management end
WiFiUDP discovery;
bool discoveryReady = false;
String mqttHost;
bool mqttConnected = false;
uint32_t nextWiFiAttempt = 0, nextMqttAttempt = 0;
uint32_t lastProbe = 0, lastPing = 0, lastRx = 0, sequence = 0;
uint32_t lastSerialStatus = 0;
uint8_t packet[1600];
size_t packetLength = 0;
String sessionId, lastProbeId;

bool due(uint32_t now, uint32_t deadline) { return (int32_t)(now - deadline) >= 0; }
void dropMqtt() { mqttConnected = false; mqttSocket.stop(); }

bool putString(uint8_t* out, size_t capacity, size_t& used, const char* text) {
  size_t length = strlen(text);
  if (length > 65535 || used + length + 2 > capacity) return false;
  out[used++] = (uint8_t)(length >> 8); out[used++] = (uint8_t)length;
  memcpy(out + used, text, length); used += length;
  return true;
}

bool sendPacket(uint8_t header, const uint8_t* data, size_t length) {
  uint8_t prefix[5]; prefix[0] = header;
  size_t count = 1, remaining = length;
  do {
    uint8_t value = remaining % 128; remaining /= 128;
    if (remaining) value |= 0x80;
    prefix[count++] = value;
  } while (remaining && count < sizeof(prefix));
  if (remaining || !mqttSocket.connected()) return false;
  if (mqttSocket.write(prefix, count) != count || mqttSocket.write(data, length) != length) {
    dropMqtt(); return false;
  }
  return true;
}

int readByte() {
  uint32_t started = millis();
  while (!mqttSocket.available()) {
    if (!mqttSocket.connected() || millis() - started >= 1800) return -1;
    delay(1);
  }
  return mqttSocket.read();
}

// Parse one bounded MQTT packet. -2 means no data yet; -1 means connection/protocol failure.
int readPacket(bool wait) {
  if (!wait && !mqttSocket.available()) return -2;
  int header = readByte();
  if (header < 0) return -1;
  size_t length = 0, multiplier = 1;
  bool complete = false;
  for (int i = 0; i < 4; ++i) {
    int value = readByte(); if (value < 0) return -1;
    length += (value & 127) * multiplier;
    if (!(value & 128)) { complete = true; break; }
    multiplier *= 128;
  }
  if (!complete || length > sizeof(packet)) return -1;
  for (size_t i = 0; i < length; ++i) {
    int value = readByte(); if (value < 0) return -1;
    packet[i] = (uint8_t)value;
  }
  packetLength = length; lastRx = millis();
  return header;
}

bool publishText(const String& text) {
  uint8_t body[1500]; size_t used = 0;
  if (!putString(body, sizeof(body), used, STATE_TOPIC) || used + text.length() > sizeof(body)) return false;
  memcpy(body + used, text.c_str(), text.length()); used += text.length();
  return sendPacket(0x30, body, used); // QoS0, retain=false; this is a connectivity probe.
}

#ifdef PARKING_OCCUPANCY
/*
 * 功能：10路数字车位检测，50ms采样、300ms稳定确认，开机/变化/每5秒完整快照上报。
 * 平台：经典ESP32-S + LY-AS-ESP32 V1.0扩展板；Mind+构建工具嵌入单文件。
 * 读取：低电平占用、true占用/false空闲/null待确认；未知数据不会伪装为空位。
 * 供电/接线：按GPIO编号连接，传感器与ESP32共地；扩展板G=GND，V=3.3V，信号接数字口S。
 * 注意：不使用GPIO1/3（串口）和GPIO12（启动配置脚）；GPIO5（A5）一般不影响启动。
 */
struct ParkingSlot {
  const char* id;
  uint8_t pin;
  int stable;
  int candidate;
  uint32_t candidateSince;
};
// SLOT_CONFIG_BEGIN
const uint8_t PARKING_OCCUPIED_LEVEL = 0;
ParkingSlot parkingSlots[] = {
  {"A1",13,-1,-1,0},
  {"A2",14,-1,-1,0},
  {"A3",26,-1,-1,0},
  {"A4",17,-1,-1,0},
  {"A5",5,-1,-1,0},
  {"B1",18,-1,-1,0},
  {"B2",25,-1,-1,0},
  {"B3",16,-1,-1,0},
  {"B4",27,-1,-1,0},
  {"B5",23,-1,-1,0},
};
// SLOT_CONFIG_END
const size_t PARKING_SLOT_COUNT = sizeof(parkingSlots)/sizeof(parkingSlots[0]);
bool parkingDirty = true, parkingRequested = false, parkingHasSample = false;
uint32_t lastParkingSample = 0, lastParkingPublish = 0, lastParkingAttempt = 0;
uint32_t parkingSequence = 0;
String lastParkingSentId,lastParkingAckId;

void initParkingSlots() {
  for (size_t i=0;i<PARKING_SLOT_COUNT;++i) pinMode(parkingSlots[i].pin,INPUT_PULLUP);
  Serial.println("Parking sensing enabled: low=occupied, 300ms debounce, 5s heartbeat.");
}

void sampleParking(uint32_t now) {
  if (parkingHasSample && now-lastParkingSample<50) return;
  bool gap=!parkingHasSample || now-lastParkingSample>250;
  lastParkingSample=now;parkingHasSample=true;
  for (size_t i=0;i<PARKING_SLOT_COUNT;++i) {
    ParkingSlot& slot=parkingSlots[i];
    int value=digitalRead(slot.pin)==PARKING_OCCUPIED_LEVEL ? 1 : 0;
    if (gap || slot.candidate!=value) { slot.candidate=value;slot.candidateSince=now; }
    if (now-slot.candidateSince>=300 && slot.stable!=value) {
      slot.stable=value;parkingDirty=true;
      Serial.print("Parking ");Serial.print(slot.id);Serial.println(value ? " occupied" : " free");
    }
  }
}

String parkingSnapshot() {
  String payload="{\"version\":1,\"type\":\"parking_state\",\"source\":\"parking_sensor\",\"session\":\""+sessionId+
      "\",\"seq\":"+String(++parkingSequence)+",\"slots\":{";
  for (size_t i=0;i<PARKING_SLOT_COUNT;++i) {
    if (i) payload+=',';
    payload=payload+"\""+parkingSlots[i].id+"\":"+
      (parkingSlots[i].stable<0 ? "null" : parkingSlots[i].stable ? "true" : "false");
  }
  payload=payload+"}}";
  return payload;
}

void sendParkingIfDue(uint32_t now) {
  if (now-lastParkingAttempt<200) return;
  if (!parkingDirty && !parkingRequested && now-lastParkingPublish<5000) return;
  lastParkingAttempt=now;
  String payload=parkingSnapshot();
  if (publishText(payload)) {
    parkingDirty=false;parkingRequested=false;lastParkingPublish=now;
    lastParkingSentId=sessionId+"-"+String(parkingSequence);
    Serial.print("Parking snapshot sent: ");Serial.println(payload);
  }
}

#endif

bool connectMqtt() {
  mqttSocket.stop(); mqttSocket.setTimeout(1800);
  if (!mqttHost.length() || !mqttSocket.connect(mqttHost.c_str(), MQTT_PORT)) {
    Serial.println("MQTT TCP failed: check controller IP / port 1883 / SIoT V2"); return false;
  }
  uint8_t body[512] = {0,4,'M','Q','T','T',4,2,0,20};
  size_t used = 10;
  bool authentication = strlen(MQTT_USER) > 0;
  if (authentication) body[7] |= 0xC0;
#ifdef PARKING_OCCUPANCY
  body[7] |= 0x24; // QoS0 retained last will
#endif
  String clientId = "parking-probe-" + sessionId;
  bool validConfig=putString(body,sizeof(body),used,clientId.c_str());
#ifdef PARKING_OCCUPANCY
  String will="{\"type\":\"parking_presence\",\"source\":\"parking_sensor\",\"session\":\""+sessionId+"\",\"status\":\"offline\"}";
  validConfig=validConfig && putString(body,sizeof(body),used,STATE_TOPIC) && putString(body,sizeof(body),used,will.c_str());
#endif
  if (authentication) validConfig=validConfig && putString(body,sizeof(body),used,MQTT_USER) && putString(body,sizeof(body),used,MQTT_PASSWORD);
  if (!validConfig) {
    Serial.println("MQTT config strings too long"); dropMqtt(); return false;
  }
  if (!sendPacket(0x10,body,used)) return false;
  int type = readPacket(true);
  if (type != 0x20 || packetLength != 2 || packet[1] != 0) {
    Serial.print("MQTT refused/timeout rc="); Serial.println(type == 0x20 && packetLength==2 ? packet[1] : -1);
    dropMqtt(); return false;
  }
  used = 0; body[used++] = 0; body[used++] = 1; // subscription packet ID
  if (!putString(body,sizeof(body),used,COMMAND_TOPIC)) { dropMqtt(); return false; }
  body[used++] = 0;
  if (!sendPacket(0x82,body,used)) return false;
  type = readPacket(true);
  if (type != 0x90 || packetLength != 3 || packet[0] != 0 || packet[1] != 1 || packet[2] == 0x80) {
    Serial.println("MQTT subscribe failed: create parking_command topic"); dropMqtt(); return false;
  }
  mqttConnected = true; lastRx = lastPing = millis(); lastProbe = millis() - 3000;
#ifdef PARKING_OCCUPANCY
  parkingDirty=true;lastParkingPublish=millis()-5000;lastParkingAckId="";
#endif
  Serial.println("MQTT connected and subscribed");
  return true;
}

// Read simple string fields used by the controlled test response (supports JSON whitespace).
String jsonString(const String& text, const char* key) {
  String marker = String("\"") + key + "\"";
  int start = text.indexOf(marker); if (start < 0) return "";
  start = text.indexOf(':', start + marker.length()); if (start < 0) return "";
  start++;
  while (start < (int)text.length() && (text[start]==' ' || text[start]=='\t' || text[start]=='\r' || text[start]=='\n')) start++;
  if (text[start] != '"') return "";
  int end = text.indexOf('"',start+1); if (end < 0) return "";
  return text.substring(start+1,end);
}

void receiveMqtt() {
  int type = readPacket(false);
  if (type == -2) return;
  if (type < 0) { Serial.println("MQTT disconnected/invalid packet"); dropMqtt(); return; }
  if ((type & 0xF0) != 0x30) return; // PINGRESP is already accounted for in lastRx.
  if (packetLength < 2) { dropMqtt(); return; }
  size_t topicLength = ((size_t)packet[0]<<8) | packet[1];
  size_t offset = 2 + topicLength;
  if (offset > packetLength) { dropMqtt(); return; }
  if (type & 6) {
    if (offset+2 > packetLength) { dropMqtt(); return; }
    uint8_t ack[2] = {packet[offset],packet[offset+1]}; offset += 2;
    if ((type & 6)==2) sendPacket(0x40,ack,2);
    else { dropMqtt(); return; }
  }
  String payload;
  for (size_t i=offset;i<packetLength;++i) payload += (char)packet[i];
#ifdef PARKING_OCCUPANCY
  if (jsonString(payload,"type")=="parking_query") parkingRequested=true;
  if (jsonString(payload,"type")=="parking_state_ack" &&
      jsonString(payload,"id")==lastParkingSentId && lastParkingSentId.length()>0 &&
      !(lastParkingAckId==lastParkingSentId)) {
    lastParkingAckId=lastParkingSentId;
    Serial.print("Controller applied snapshot: ");Serial.println(lastParkingAckId);
  }
#endif
  if (jsonString(payload,"type")=="parking_probe_ack" && jsonString(payload,"id")==lastProbeId) {
    Serial.print("Controller confirmed, id="); Serial.println(lastProbeId);
  }
}

void pollDiscovery() {
  // Follow the management end's beacon only while disconnected; never leave a working broker.
  if (!discoveryReady) { discoveryReady = discovery.begin(DISCOVERY_PORT); if (!discoveryReady) return; }
  int size = discovery.parsePacket();
  if (size <= 0) return;
  char text[200];
  int n = discovery.read((uint8_t*)text, sizeof(text) - 1);
  if (n <= 0) return;
  text[n] = 0;
  if (!strstr(text, "parking_controller")) return;
  String ip = discovery.remoteIP().toString();
  if (mqttConnected || !ip.length() || ip == mqttHost) return;
  mqttHost = ip; nextMqttAttempt = millis();
  Serial.print("[DISCOVERY] management end at "); Serial.println(ip);
}

void setup() {
  Serial.begin(115200); delay(500);
  Serial.println("[BOOT] ESP32 network probe started, serial=115200");
  char id[17]; snprintf(id,sizeof(id),"%08lx%08lx",(unsigned long)esp_random(),(unsigned long)esp_random());
  sessionId = id;
  mqttHost = MQTT_HOST;
#ifdef PARKING_OCCUPANCY
  initParkingSlots();
#endif
  WiFi.mode(WIFI_STA);
#ifdef PARKING_OCCUPANCY
  Serial.println("ESP32 parking sensing. WiFi/MQTT transport matches the verified probe.");
#else
  Serial.println("ESP32 WiFi + MQTT probe. No parking sensors are read.");
#endif
  if (!strlen(WIFI_SSID)) Serial.println("Fill WIFI_SSID / WIFI_PASSWORD in CONFIG first.");
  if (!strlen(MQTT_HOST)) Serial.println("MQTT_HOST empty: will wait for the management end's broadcast.");
}

void loop() {
  uint32_t now = millis();
#ifdef PARKING_OCCUPANCY
  sampleParking(now);
#endif
  if (now - lastSerialStatus >= 2000) {
    lastSerialStatus = now;
    Serial.print("[APP alive] uptime_s="); Serial.print(now / 1000);
    Serial.print(" WiFi_status="); Serial.print(WiFi.status());
    Serial.print(" MQTT="); Serial.print(mqttConnected ? "connected" : "disconnected");
    Serial.print(" host="); Serial.println(mqttHost.length() ? mqttHost.c_str() : "(waiting)");
#ifdef PARKING_OCCUPANCY
    Serial.print("[PARKING] Controller_ack=");
    Serial.println(lastParkingSentId.length()>0 && lastParkingAckId==lastParkingSentId ? "confirmed" : "waiting");
#endif
    if (!strlen(WIFI_SSID)) Serial.println("[CONFIG] WIFI_SSID is empty: fill the hotspot name first.");
    if (!mqttHost.length()) Serial.println("[CONFIG] management end IP unknown: waiting for its broadcast.");
  }
  if (!strlen(WIFI_SSID)) { delay(1000); return; }
  if (WiFi.status() != WL_CONNECTED) {
    if (mqttConnected) dropMqtt();
    if (discoveryReady) { discovery.stop(); discoveryReady = false; }
    if (due(now,nextWiFiAttempt)) {
      WiFi.disconnect(); WiFi.begin(WIFI_SSID,WIFI_PASSWORD);
      Serial.println("WiFi connecting..."); nextWiFiAttempt = now + 15000;
    }
    delay(20); return;
  }
  pollDiscovery();
  if (!mqttConnected) {
    if (due(now,nextMqttAttempt) && mqttHost.length()) {
      Serial.print("WiFi connected, IP="); Serial.println(WiFi.localIP());
      connectMqtt(); nextMqttAttempt = millis() + 3000;
    }
    delay(20); return;
  }
  receiveMqtt();
  if (!mqttConnected) return;
  now = millis();
#ifdef PARKING_OCCUPANCY
  sendParkingIfDue(now);
#else
  if (now-lastProbe >= 3000) {
    lastProbeId = sessionId + "-" + String(++sequence);
    String payload = "{\"version\":1,\"type\":\"parking_probe\",\"source\":\"parking_sensor\",\"session\":\"" + sessionId +
      "\",\"id\":\"" + lastProbeId + "\",\"seq\":" + String(sequence) + ",\"message\":\"ESP32 WiFi MQTT test\"}";
    if (publishText(payload)) { Serial.print("Test message sent: "); Serial.println(lastProbeId); }
    lastProbe = now;
  }
#endif
  if (now-lastPing >= 10000) {
    uint8_t empty = 0; if (!sendPacket(0xC0,&empty,0)) dropMqtt(); lastPing = now;
  }
  if (now-lastRx > 30000) { Serial.println("MQTT no response; reconnect"); dropMqtt(); }
  delay(10);
}
