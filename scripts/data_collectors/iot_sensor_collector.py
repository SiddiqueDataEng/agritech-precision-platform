"""
IoT Sensor Data Collector for Agricultural Systems
Handles LoRaWAN, WiFi, and cellular agricultural sensors
"""

import os
import json
import logging
import time
from typing import Dict, List, Any, Optional
from datetime import datetime, timedelta
import paho.mqtt.client as mqtt
import requests
from dataclasses import dataclass
import struct

@dataclass
class SensorReading:
    """Agricultural sensor reading data structure"""
    sensor_id: str
    sensor_type: str
    timestamp: datetime
    location: Dict[str, float]  # lat, lon, elevation
    readings: Dict[str, float]
    battery_level: Optional[float] = None
    signal_strength: Optional[int] = None
    quality_flags: Optional[Dict[str, bool]] = None

class LoRaWANCollector:
    """LoRaWAN sensor data collector for agricultural IoT"""
    
    def __init__(self):
        self.app_eui = os.getenv('LORAWAN_APP_EUI')
        self.app_key = os.getenv('LORAWAN_APP_KEY')
        self.network_server_url = os.getenv('LORAWAN_NETWORK_SERVER', 'https://eu1.cloud.thethings.network')
        self.api_key = os.getenv('TTN_API_KEY')
        
        # Setup logging
        logging.basicConfig(level=logging.INFO)
        self.logger = logging.getLogger(__name__)
        
        # Sensor type mappings
        self.sensor_decoders = {
            'soil_moisture': self._decode_soil_moisture,
            'weather_station': self._decode_weather_station,
            'leaf_wetness': self._decode_leaf_wetness,
            'livestock_tracker': self._decode_livestock_tracker,
            'irrigation_controller': self._decode_irrigation_controller
        }
    
    def collect_sensor_data(self, hours_back: int = 1) -> List[SensorReading]:
        """Collect sensor data from LoRaWAN network"""
        try:
            end_time = datetime.now()
            start_time = end_time - timedelta(hours=hours_back)
            
            headers = {
                'Authorization': f'Bearer {self.api_key}',
                'Accept': 'application/json'
            }
            
            # Get device list
            devices_url = f"{self.network_server_url}/api/v3/applications/{self.app_eui}/devices"
            devices_response = requests.get(devices_url, headers=headers)
            devices_response.raise_for_status()
            
            devices = devices_response.json().get('end_devices', [])
            
            all_readings = []
            
            for device in devices:
                device_id = device['ids']['device_id']
                
                try:
                    # Get uplink messages for device
                    messages_url = f"{self.network_server_url}/api/v3/applications/{self.app_eui}/devices/{device_id}/packages/storage/uplink_message"
                    
                    params = {
                        'after': start_time.isoformat(),
                        'before': end_time.isoformat(),
                        'limit': 1000
                    }
                    
                    messages_response = requests.get(messages_url, headers=headers, params=params)
                    messages_response.raise_for_status()
                    
                    messages = messages_response.json().get('result', {}).get('uplink_messages', [])
                    
                    for message in messages:
                        reading = self._process_lorawan_message(device_id, message)
                        if reading:
                            all_readings.append(reading)
                
                except Exception as e:
                    self.logger.error(f"Error collecting data from device {device_id}: {str(e)}")
                    continue
            
            self.logger.info(f"Collected {len(all_readings)} LoRaWAN sensor readings")
            return all_readings
            
        except Exception as e:
            self.logger.error(f"Error collecting LoRaWAN sensor data: {str(e)}")
            return []
    
    def _process_lorawan_message(self, device_id: str, message: Dict[str, Any]) -> Optional[SensorReading]:
        """Process individual LoRaWAN uplink message"""
        try:
            # Extract basic message info
            received_at = datetime.fromisoformat(message['received_at'].replace('Z', '+00:00'))
            
            # Get location from metadata
            location = self._extract_location(message.get('uplink_message', {}).get('locations', {}))
            
            # Get signal quality
            rx_metadata = message.get('uplink_message', {}).get('rx_metadata', [{}])[0]
            signal_strength = rx_metadata.get('rssi')
            
            # Decode payload
            payload = message.get('uplink_message', {}).get('frm_payload')
            if not payload:
                return None
            
            # Determine sensor type from device profile or payload
            sensor_type = self._determine_sensor_type(device_id, payload)
            
            # Decode sensor readings
            readings = self._decode_payload(sensor_type, payload)
            if not readings:
                return None
            
            return SensorReading(
                sensor_id=device_id,
                sensor_type=sensor_type,
                timestamp=received_at,
                location=location,
                readings=readings,
                signal_strength=signal_strength,
                quality_flags=self._assess_data_quality(readings, signal_strength)
            )
            
        except Exception as e:
            self.logger.error(f"Error processing LoRaWAN message: {str(e)}")
            return None
    
    def _extract_location(self, locations: Dict[str, Any]) -> Dict[str, float]:
        """Extract GPS coordinates from message"""
        default_location = {'latitude': 0.0, 'longitude': 0.0, 'elevation': 0.0}
        
        if 'user' in locations:
            user_location = locations['user']
            return {
                'latitude': user_location.get('latitude', 0.0),
                'longitude': user_location.get('longitude', 0.0),
                'elevation': user_location.get('altitude', 0.0)
            }
        
        return default_location
    
    def _determine_sensor_type(self, device_id: str, payload: str) -> str:
        """Determine sensor type from device ID or payload"""
        # Simple heuristic based on device ID prefix
        if device_id.startswith('soil'):
            return 'soil_moisture'
        elif device_id.startswith('weather'):
            return 'weather_station'
        elif device_id.startswith('leaf'):
            return 'leaf_wetness'
        elif device_id.startswith('livestock'):
            return 'livestock_tracker'
        elif device_id.startswith('irrigation'):
            return 'irrigation_controller'
        else:
            return 'generic_sensor'
    
    def _decode_payload(self, sensor_type: str, payload: str) -> Dict[str, float]:
        """Decode sensor payload based on type"""
        try:
            # Convert base64 payload to bytes
            import base64
            payload_bytes = base64.b64decode(payload)
            
            # Use appropriate decoder
            decoder = self.sensor_decoders.get(sensor_type, self._decode_generic)
            return decoder(payload_bytes)
            
        except Exception as e:
            self.logger.error(f"Error decoding payload: {str(e)}")
            return {}
    
    def _decode_soil_moisture(self, payload: bytes) -> Dict[str, float]:
        """Decode soil moisture sensor payload"""
        try:
            # Assuming payload format: [moisture_1, moisture_2, moisture_3, temperature, battery]
            # Each value is 2 bytes (uint16)
            if len(payload) >= 10:
                values = struct.unpack('>5H', payload[:10])  # Big-endian, 5 unsigned shorts
                
                return {
                    'soil_moisture_10cm': values[0] / 100.0,  # Convert to percentage
                    'soil_moisture_20cm': values[1] / 100.0,
                    'soil_moisture_30cm': values[2] / 100.0,
                    'soil_temperature': (values[3] - 2731) / 10.0,  # Convert from decidegrees Kelvin to Celsius
                    'battery_voltage': values[4] / 1000.0  # Convert to volts
                }
        except Exception as e:
            self.logger.error(f"Error decoding soil moisture payload: {str(e)}")
        
        return {}
    
    def _decode_weather_station(self, payload: bytes) -> Dict[str, float]:
        """Decode weather station payload"""
        try:
            # Assuming payload format: [temp, humidity, pressure, wind_speed, wind_dir, rainfall, battery]
            if len(payload) >= 14:
                values = struct.unpack('>7H', payload[:14])
                
                return {
                    'air_temperature': (values[0] - 2731) / 10.0,  # Celsius
                    'relative_humidity': values[1] / 100.0,  # Percentage
                    'atmospheric_pressure': values[2] / 10.0,  # hPa
                    'wind_speed': values[3] / 100.0,  # m/s
                    'wind_direction': values[4],  # degrees
                    'rainfall': values[5] / 100.0,  # mm
                    'battery_voltage': values[6] / 1000.0  # volts
                }
        except Exception as e:
            self.logger.error(f"Error decoding weather station payload: {str(e)}")
        
        return {}
    
    def _decode_leaf_wetness(self, payload: bytes) -> Dict[str, float]:
        """Decode leaf wetness sensor payload"""
        try:
            # Assuming payload format: [wetness_1, wetness_2, temperature, humidity, battery]
            if len(payload) >= 10:
                values = struct.unpack('>5H', payload[:10])
                
                return {
                    'leaf_wetness_1': values[0] / 100.0,  # Percentage
                    'leaf_wetness_2': values[1] / 100.0,
                    'leaf_temperature': (values[2] - 2731) / 10.0,  # Celsius
                    'relative_humidity': values[3] / 100.0,  # Percentage
                    'battery_voltage': values[4] / 1000.0  # volts
                }
        except Exception as e:
            self.logger.error(f"Error decoding leaf wetness payload: {str(e)}")
        
        return {}
    
    def _decode_livestock_tracker(self, payload: bytes) -> Dict[str, float]:
        """Decode livestock tracker payload"""
        try:
            # Assuming payload format: [activity_level, temperature, battery, gps_lat, gps_lon]
            if len(payload) >= 18:
                # First 6 bytes: activity, temp, battery (uint16 each)
                # Next 8 bytes: GPS coordinates (int32 each)
                basic_values = struct.unpack('>3H', payload[:6])
                gps_values = struct.unpack('>2i', payload[6:14])
                
                return {
                    'activity_level': basic_values[0],  # Activity units
                    'body_temperature': (basic_values[1] - 2731) / 10.0,  # Celsius
                    'battery_voltage': basic_values[2] / 1000.0,  # volts
                    'gps_latitude': gps_values[0] / 1000000.0,  # degrees
                    'gps_longitude': gps_values[1] / 1000000.0  # degrees
                }
        except Exception as e:
            self.logger.error(f"Error decoding livestock tracker payload: {str(e)}")
        
        return {}
    
    def _decode_irrigation_controller(self, payload: bytes) -> Dict[str, float]:
        """Decode irrigation controller payload"""
        try:
            # Assuming payload format: [valve_status, flow_rate, pressure, soil_moisture, battery]
            if len(payload) >= 10:
                values = struct.unpack('>5H', payload[:10])
                
                return {
                    'valve_status': values[0],  # 0=closed, 1=open
                    'flow_rate': values[1] / 100.0,  # L/min
                    'water_pressure': values[2] / 100.0,  # bar
                    'soil_moisture': values[3] / 100.0,  # percentage
                    'battery_voltage': values[4] / 1000.0  # volts
                }
        except Exception as e:
            self.logger.error(f"Error decoding irrigation controller payload: {str(e)}")
        
        return {}
    
    def _decode_generic(self, payload: bytes) -> Dict[str, float]:
        """Generic payload decoder for unknown sensor types"""
        try:
            # Simple approach: assume all values are uint16
            num_values = len(payload) // 2
            if num_values > 0:
                values = struct.unpack(f'>{num_values}H', payload[:num_values*2])
                
                readings = {}
                for i, value in enumerate(values):
                    readings[f'sensor_value_{i}'] = float(value)
                
                return readings
        except Exception as e:
            self.logger.error(f"Error decoding generic payload: {str(e)}")
        
        return {}
    
    def _assess_data_quality(self, readings: Dict[str, float], signal_strength: Optional[int]) -> Dict[str, bool]:
        """Assess data quality flags"""
        quality_flags = {
            'valid_readings': len(readings) > 0,
            'strong_signal': signal_strength is not None and signal_strength > -100,
            'reasonable_values': True,
            'complete_data': True
        }
        
        # Check for reasonable sensor values
        for key, value in readings.items():
            if 'temperature' in key.lower():
                if value < -50 or value > 80:  # Extreme temperature check
                    quality_flags['reasonable_values'] = False
            elif 'humidity' in key.lower() or 'moisture' in key.lower():
                if value < 0 or value > 100:  # Percentage check
                    quality_flags['reasonable_values'] = False
            elif 'battery' in key.lower():
                if value < 0 or value > 5:  # Battery voltage check
                    quality_flags['reasonable_values'] = False
        
        return quality_flags

class WiFiSensorCollector:
    """WiFi-based agricultural sensor collector"""
    
    def __init__(self):
        self.mqtt_broker = os.getenv('MQTT_BROKER', 'localhost')
        self.mqtt_port = int(os.getenv('MQTT_PORT', 1883))
        self.mqtt_username = os.getenv('MQTT_USERNAME')
        self.mqtt_password = os.getenv('MQTT_PASSWORD')
        
        # Setup logging
        logging.basicConfig(level=logging.INFO)
        self.logger = logging.getLogger(__name__)
        
        # MQTT client
        self.mqtt_client = mqtt.Client()
        self.sensor_data = []
        
        # Setup MQTT callbacks
        self.mqtt_client.on_connect = self._on_mqtt_connect
        self.mqtt_client.on_message = self._on_mqtt_message
        self.mqtt_client.on_disconnect = self._on_mqtt_disconnect
        
        if self.mqtt_username and self.mqtt_password:
            self.mqtt_client.username_pw_set(self.mqtt_username, self.mqtt_password)
    
    def start_collection(self, topics: List[str] = None) -> None:
        """Start collecting data from MQTT topics"""
        try:
            if topics is None:
                topics = [
                    'agriculture/+/soil_moisture',
                    'agriculture/+/weather',
                    'agriculture/+/irrigation',
                    'agriculture/+/greenhouse'
                ]
            
            self.mqtt_client.connect(self.mqtt_broker, self.mqtt_port, 60)
            
            for topic in topics:
                self.mqtt_client.subscribe(topic)
                self.logger.info(f"Subscribed to MQTT topic: {topic}")
            
            self.mqtt_client.loop_start()
            
        except Exception as e:
            self.logger.error(f"Error starting MQTT collection: {str(e)}")
            raise
    
    def stop_collection(self) -> None:
        """Stop MQTT data collection"""
        try:
            self.mqtt_client.loop_stop()
            self.mqtt_client.disconnect()
            self.logger.info("Stopped MQTT data collection")
        except Exception as e:
            self.logger.error(f"Error stopping MQTT collection: {str(e)}")
    
    def get_collected_data(self) -> List[SensorReading]:
        """Get collected sensor data"""
        data = self.sensor_data.copy()
        self.sensor_data.clear()  # Clear after retrieval
        return data
    
    def _on_mqtt_connect(self, client, userdata, flags, rc):
        """MQTT connection callback"""
        if rc == 0:
            self.logger.info("Connected to MQTT broker")
        else:
            self.logger.error(f"Failed to connect to MQTT broker: {rc}")
    
    def _on_mqtt_message(self, client, userdata, msg):
        """MQTT message callback"""
        try:
            topic_parts = msg.topic.split('/')
            if len(topic_parts) >= 3:
                sensor_id = topic_parts[1]
                sensor_type = topic_parts[2]
                
                # Parse JSON payload
                payload = json.loads(msg.payload.decode('utf-8'))
                
                # Create sensor reading
                reading = SensorReading(
                    sensor_id=sensor_id,
                    sensor_type=sensor_type,
                    timestamp=datetime.now(),
                    location=payload.get('location', {'latitude': 0.0, 'longitude': 0.0, 'elevation': 0.0}),
                    readings=payload.get('readings', {}),
                    battery_level=payload.get('battery_level'),
                    signal_strength=payload.get('signal_strength'),
                    quality_flags=payload.get('quality_flags', {})
                )
                
                self.sensor_data.append(reading)
                self.logger.debug(f"Received data from sensor {sensor_id}")
                
        except Exception as e:
            self.logger.error(f"Error processing MQTT message: {str(e)}")
    
    def _on_mqtt_disconnect(self, client, userdata, rc):
        """MQTT disconnection callback"""
        self.logger.info("Disconnected from MQTT broker")

class AgricultureIoTCollector:
    """Main collector class for agricultural IoT sensors"""
    
    def __init__(self):
        self.lorawan_collector = LoRaWANCollector()
        self.wifi_collector = WiFiSensorCollector()
        
        # Setup logging
        logging.basicConfig(level=logging.INFO)
        self.logger = logging.getLogger(__name__)
    
    def collect_all_sensor_data(self, hours_back: int = 1) -> List[Dict[str, Any]]:
        """Collect data from all sensor types"""
        all_readings = []
        
        try:
            # Collect LoRaWAN data
            lorawan_readings = self.lorawan_collector.collect_sensor_data(hours_back)
            
            # Collect WiFi/MQTT data
            wifi_readings = self.wifi_collector.get_collected_data()
            
            # Combine all readings
            all_sensor_readings = lorawan_readings + wifi_readings
            
            # Convert to dictionary format
            for reading in all_sensor_readings:
                reading_dict = {
                    'sensor_id': reading.sensor_id,
                    'sensor_type': reading.sensor_type,
                    'timestamp': reading.timestamp.isoformat(),
                    'location': reading.location,
                    'readings': reading.readings,
                    'battery_level': reading.battery_level,
                    'signal_strength': reading.signal_strength,
                    'quality_flags': reading.quality_flags or {},
                    'collection_method': 'lorawan' if reading in lorawan_readings else 'wifi'
                }
                all_readings.append(reading_dict)
            
            self.logger.info(f"Collected {len(all_readings)} total sensor readings")
            return all_readings
            
        except Exception as e:
            self.logger.error(f"Error collecting sensor data: {str(e)}")
            return []
    
    def start_realtime_collection(self) -> None:
        """Start real-time data collection"""
        try:
            self.wifi_collector.start_collection()
            self.logger.info("Started real-time sensor data collection")
        except Exception as e:
            self.logger.error(f"Error starting real-time collection: {str(e)}")
            raise
    
    def stop_realtime_collection(self) -> None:
        """Stop real-time data collection"""
        try:
            self.wifi_collector.stop_collection()
            self.logger.info("Stopped real-time sensor data collection")
        except Exception as e:
            self.logger.error(f"Error stopping real-time collection: {str(e)}")