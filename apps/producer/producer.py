"""
Device Event Producer for OTAP Platform

Simulates high-volume telemetry from distributed devices.
Sends events to Kafka raw-events topic with configurable rate.
"""

import json
import time
import random
import uuid
import logging
from datetime import datetime
from typing import Dict, Any, List
from dataclasses import dataclass, asdict

from confluent_kafka import Producer
from confluent_kafka.schema_registry import SchemaRegistryClient
from confluent_kafka.schema_registry.avro import AvroSerializer
from confluent_kafka.serialization import StringSerializer, SerializationContext, MessageField

# Logging configuration
logging.basicConfig(
    level=logging.INFO,
    format='%(asctime)s - %(name)s - %(levelname)s - %(message)s'
)
logger = logging.getLogger(__name__)

# Configuration
KAFKA_BOOTSTRAP_SERVERS = 'localhost:9092'
SCHEMA_REGISTRY_URL = 'http://localhost:8081'
TOPIC_NAME = 'raw-events'
EVENTS_PER_SECOND = 100
DEVICE_COUNT = 50

@dataclass
class DeviceEvent:
    """Data class for device telemetry events"""
    event_id: str
    device_id: str
    ts: int
    latitude: float
    longitude: float
    speed: float
    event_type: str
    payload: Dict[str, Any]

class DeviceSimulator:
    """Simulates a fleet of devices generating telemetry"""
    
    DEVICE_TYPES = ['vehicle', 'sensor', 'gateway']
    EVENT_TYPES = ['telemetry', 'alert', 'status', 'diagnostic']
    
    # Major cities for realistic coordinates
    LOCATIONS = [
        {'name': 'San Francisco', 'lat': 37.7749, 'lon': -122.4194},
        {'name': 'New York', 'lat': 40.7128, 'lon': -74.0060},
        {'name': 'Chicago', 'lat': 41.8781, 'lon': -87.6298},
        {'name': 'Austin', 'lat': 30.2672, 'lon': -97.7431},
        {'name': 'Seattle', 'lat': 47.6062, 'lon': -122.3321},
    ]
    
    def __init__(self, device_count: int = DEVICE_COUNT):
        self.devices = self._initialize_devices(device_count)
        logger.info(f"Initialized {device_count} simulated devices")
    
    def _initialize_devices(self, count: int) -> List[Dict[str, Any]]:
        """Initialize device fleet with random properties"""
        devices = []
        for i in range(count):
            location = random.choice(self.LOCATIONS)
            device = {
                'device_id': f'DEV-{str(i+1).zfill(4)}',
                'device_type': random.choice(self.DEVICE_TYPES),
                'latitude': location['lat'] + random.uniform(-0.5, 0.5),
                'longitude': location['lon'] + random.uniform(-0.5, 0.5),
                'speed': random.uniform(0, 100),
                'heading': random.uniform(0, 360),
                'battery_level': random.randint(20, 100),
                'temperature': random.uniform(15, 35)
            }
            devices.append(device)
        return devices
    
    def generate_event(self) -> DeviceEvent:
        """Generate a random telemetry event"""
        device = random.choice(self.devices)
        
        # Update device state (simulate movement)
        device['latitude'] += random.uniform(-0.001, 0.001)
        device['longitude'] += random.uniform(-0.001, 0.001)
        device['speed'] = max(0, device['speed'] + random.uniform(-5, 5))
        device['heading'] = (device['heading'] + random.uniform(-10, 10)) % 360
        device['battery_level'] = max(0, device['battery_level'] - random.uniform(0, 0.1))
        device['temperature'] = device['temperature'] + random.uniform(-0.5, 0.5)
        
        # Occasionally generate anomalies
        if random.random() < 0.05:  # 5% chance
            device['speed'] = random.uniform(120, 180)  # High speed anomaly
        
        event = DeviceEvent(
            event_id=str(uuid.uuid4()),
            device_id=device['device_id'],
            ts=int(time.time() * 1000),  # milliseconds
            latitude=round(device['latitude'], 6),
            longitude=round(device['longitude'], 6),
            speed=round(device['speed'], 2),
            event_type=random.choice(self.EVENT_TYPES),
            payload={
                'device_type': device['device_type'],
                'heading': round(device['heading'], 2),
                'battery_level': device['battery_level'],
                'temperature': round(device['temperature'], 2),
                'timestamp': datetime.now().isoformat()
            }
        )
        return event

class EventProducer:
    """Kafka producer for device events"""
    
    def __init__(self):
        self.producer_config = {
            'bootstrap.servers': KAFKA_BOOTSTRAP_SERVERS,
            'client.id': 'otap-producer',
            'compression.type': 'snappy',
            'linger.ms': 10,
            'batch.size': 32768,
            'acks': 'all'
        }
        self.producer = Producer(self.producer_config)
        self.string_serializer = StringSerializer('utf_8')
        logger.info("Kafka producer initialized")
    
    def delivery_report(self, err, msg):
        """Callback for delivery reports"""
        if err is not None:
            logger.error(f'Message delivery failed: {err}')
        else:
            logger.debug(f'Message delivered to {msg.topic()} [{msg.partition()}]')
    
    def produce_event(self, event: DeviceEvent):
        """Produce event to Kafka"""
        try:
            # Convert event to JSON
            event_dict = asdict(event)
            event_json = json.dumps(event_dict)
            
            # Produce to Kafka
            self.producer.produce(
                topic=TOPIC_NAME,
                key=self.string_serializer(event.device_id),
                value=event_json.encode('utf-8'),
                callback=self.delivery_report
            )
            
            # Trigger callbacks
            self.producer.poll(0)
            
        except Exception as e:
            logger.error(f"Failed to produce event: {e}")
    
    def close(self):
        """Flush and close producer"""
        logger.info("Flushing remaining messages...")
        self.producer.flush()
        logger.info("Producer closed")

def main():
    """Main producer loop"""
    logger.info("Starting OTAP Device Event Producer")
    logger.info(f"Target rate: {EVENTS_PER_SECOND} events/second")
    logger.info(f"Device count: {DEVICE_COUNT}")
    logger.info(f"Kafka brokers: {KAFKA_BOOTSTRAP_SERVERS}")
    logger.info(f"Topic: {TOPIC_NAME}")
    
    simulator = DeviceSimulator()
    producer = EventProducer()
    
    try:
        events_produced = 0
        start_time = time.time()
        
        while True:
            loop_start = time.time()
            
            # Produce events for this second
            for _ in range(EVENTS_PER_SECOND):
                event = simulator.generate_event()
                producer.produce_event(event)
                events_produced += 1
            
            # Calculate stats every 10 seconds
            elapsed = time.time() - start_time
            if elapsed >= 10:
                rate = events_produced / elapsed
                logger.info(f"Produced {events_produced} events ({rate:.2f} events/sec)")
                events_produced = 0
                start_time = time.time()
            
            # Sleep to maintain target rate
            loop_duration = time.time() - loop_start
            sleep_time = max(0, 1.0 - loop_duration)
            time.sleep(sleep_time)
            
    except KeyboardInterrupt:
        logger.info("Shutting down producer...")
    finally:
        producer.close()
        logger.info("Producer shut down successfully")

if __name__ == '__main__':
    main()
