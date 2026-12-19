// Purpose: exercise generated MQTT framing/handshake and controller receipt without a board.
// The firmware source is included by the compiler using -include, with host WiFi mocks.
#include "WiFi.h"
#include <cassert>
#include <iostream>
uint32_t testMillis=0;
int hostPinValues[40];
SerialMock Serial;
WiFiMock WiFi;
bool wireConnected=false;
std::deque<uint8_t> incoming;
std::deque<std::string> udpPackets;
std::string udpRemote;
std::vector<uint8_t> transmit;
std::vector<std::vector<uint8_t>> messages;
void wireWrite(const uint8_t* data,size_t n){
 transmit.insert(transmit.end(),data,data+n);
 if(transmit.size()<2)return;
 size_t index=1,length=0,multiplier=1;
 while(index<transmit.size()){
  uint8_t b=transmit[index++];length+=(b&127)*multiplier;
  if(!(b&128))break;
  multiplier*=128;
 }
 if(transmit.size()<index+length)return;
 uint8_t type=transmit[0];messages.push_back(transmit);
 if(type==0x10){for(uint8_t b:{0x20,0x02,0x00,0x00})incoming.push_back(b);}
 if(type==0x82){for(uint8_t b:{0x90,0x03,0x00,0x01,0x00})incoming.push_back(b);}
 if(type==0xc0){incoming.push_back(0xd0);incoming.push_back(0x00);}
 transmit.clear();
}
int main(){
 WIFI_SSID="test";WIFI_PASSWORD="test";MQTT_HOST="192.0.2.1";MQTT_PASSWORD="test";
#ifdef PARKING_OCCUPANCY
 for(int i=0;i<40;++i)hostPinValues[i]=1;
 hostPinValues[13]=0;
#endif
 setup();assert(connectMqtt());assert(mqttConnected);
 assert(messages[0][0]==0x10);assert(messages[1][0]==0x82);
 // Discovery: ignored while connected, followed while disconnected, non-beacons ignored.
 udpRemote="192.0.2.99";udpPackets.push_back("{\"type\":\"parking_controller\",\"mqtt_port\":1883}");
 pollDiscovery();assert(mqttHost=="192.0.2.1");
 dropMqtt();udpRemote="192.0.2.77";udpPackets.push_back("{\"type\":\"something_else\"}");
 pollDiscovery();assert(mqttHost=="192.0.2.1");
 udpPackets.push_back("{\"type\":\"parking_controller\",\"mqtt_port\":1883}");
 pollDiscovery();assert(mqttHost=="192.0.2.77");
 assert(Serial.log.find("[DISCOVERY] management end at 192.0.2.77")!=std::string::npos);
 { size_t keep=messages.size(); assert(connectMqtt()); messages.resize(keep); }
#ifdef PARKING_OCCUPANCY
 std::string connectBody(messages[0].begin(),messages[0].end());
 assert(connectBody.find("parking_presence")!=std::string::npos);
 assert(connectBody.find("\"status\":\"offline\"")!=std::string::npos);
 sampleParking(1000);assert(parkingSlots[0].stable==-1);
 sampleParking(1100);sampleParking(1200);sampleParking(1300);
 assert(parkingSlots[0].stable==1);assert(parkingSlots[1].stable==0);
 sendParkingIfDue(1300);assert(messages.back()[0]==0x30);
 std::string firstSnapshot(messages.back().begin(),messages.back().end());
 assert(firstSnapshot.find("\"type\":\"parking_state\"")!=std::string::npos);
 assert(firstSnapshot.find("\"A1\":true")!=std::string::npos);
 assert(firstSnapshot.find("\"B5\":false")!=std::string::npos);
 hostPinValues[13]=1;sampleParking(1350);sampleParking(1450);sampleParking(1550);
 assert(parkingSlots[0].stable==1);sampleParking(1650);assert(parkingSlots[0].stable==0);
 parkingDirty=false;parkingRequested=false;lastParkingPublish=2000;lastParkingAttempt=2000;
 size_t before=messages.size();sendParkingIfDue(6999);assert(messages.size()==before);
 sendParkingIfDue(7000);assert(messages.size()==before+1);
 std::string ackBody=std::string("{\"type\":\"parking_state_ack\",\"id\":\"")+lastParkingSentId.c_str()+"\"}";
 std::string ackTopic=COMMAND_TOPIC;size_t ackLength=2+ackTopic.size()+ackBody.size();
 assert(ackLength<128);incoming.push_back(0x30);incoming.push_back((uint8_t)ackLength);
 incoming.push_back(0);incoming.push_back((uint8_t)ackTopic.size());
 for(char c:ackTopic)incoming.push_back((uint8_t)c);
 for(char c:ackBody)incoming.push_back((uint8_t)c);
 receiveMqtt();assert(lastParkingAckId==lastParkingSentId);
 assert(Serial.log.find("Controller applied snapshot")!=std::string::npos);
 parkingDirty=false;assert(connectMqtt());assert(parkingDirty);assert(lastParkingAckId.length()==0);
 std::cout<<"PASS: real slot debounce, state payload, initial/reconnect snapshot, heartbeat, will JSON\n";
 return 0;
#else
 loop();assert(messages.back()[0]==0x30);
 std::string sent(messages.back().begin(),messages.back().end());
 assert(sent.find("parking_probe")!=std::string::npos);
 assert(sent.find("parking_sensor")!=std::string::npos);
 std::string body=std::string("{\"type\": \"parking_probe_ack\", \"id\": \"")+lastProbeId.c_str()+"\"}";
 std::string topic=COMMAND_TOPIC;
 size_t length=2+topic.size()+body.size();assert(length<128);
 incoming.push_back(0x30);incoming.push_back((uint8_t)length);
 incoming.push_back((uint8_t)(topic.size()>>8));incoming.push_back((uint8_t)topic.size());
 for(char c:topic)incoming.push_back((uint8_t)c);
 for(char c:body)incoming.push_back((uint8_t)c);
 receiveMqtt();assert(Serial.log.find("Controller confirmed")!=std::string::npos);
 assert(jsonString(String("{\"type\":\"x\",\"id\":\"sample\"}"),"id")=="sample");
 incoming.push_back(0x30);incoming.push_back(0xff);incoming.push_back(0x7f);
 assert(readPacket(false)==-1); // Oversized packet must be rejected.
 WIFI_SSID="";testMillis=2000;lastSerialStatus=0;
 loop();assert(Serial.log.find("[APP alive]")!=std::string::npos);
 assert(Serial.log.find("WIFI_SSID is empty")!=std::string::npos);
 assert(due(10,0xfffffff0u)); // millis rollover
 std::cout<<"PASS: CONNECT/SUBACK, publish framing, controller ACK, bounds, rollover\n";
#endif
}
