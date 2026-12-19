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
