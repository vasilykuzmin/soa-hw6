from datetime import datetime, timedelta

from warehouse_events_pb2 import WarehouseEvent, EventType, Product
from producer import KafkaProducer

class EventGenerator:
    def __init__(self, producer: KafkaProducer):
        self.producer = producer

        self.event_id = 1
        self.timestamp = datetime(2026, 5, 10, 10, 0, 0)

        self.scenario = [
            {'type': EventType.PRODUCT_RECEIVED, 'products': [{'product_id': 'SKU-001', 'zone_id': 'ZONE-A', 'quantity': 100}]},
            {'type': EventType.PRODUCT_RESERVED, 'products': [{'product_id': 'SKU-001', 'zone_id': 'ZONE-A', 'quantity': 30}]},
            {'type': EventType.PRODUCT_MOVED   , 'products': [{'product_id': 'SKU-001', 'zone_id': 'ZONE-A', 'quantity': 20}, \
                                                              {'product_id': 'SKU-001', 'zone_id': 'ZONE-B', 'quantity': 20}]},
            {'type': EventType.PRODUCT_SHIPPED , 'products': [{'product_id': 'SKU-001', 'zone_id': 'ZONE-A', 'quantity': 20}]},
            {'type': EventType.ORDER_CREATED   , 'products': [{'product_id': 'SKU-001', 'zone_id': 'ZONE-A', 'quantity': 15}], 'order_id': 1},
            {'type': EventType.ORDER_COMPLETED , 'order_id': 1},
            


            {'type': EventType.PRODUCT_RECEIVED, 'products': [{'product_id': 'SKU-002', 'zone_id': 'ZONE-A', 'quantity': 50}], 'event_id': 7},
            {'type': EventType.PRODUCT_RECEIVED, 'products': [{'product_id': 'SKU-002', 'zone_id': 'ZONE-A', 'quantity': 50}], 'event_id': 7},



            {'type': EventType.PRODUCT_RECEIVED, 'products': [{'product_id': 'SKU-003', 'zone_id': 'ZONE-A', 'quantity': 100}]},



            {'type': EventType.PRODUCT_RECEIVED, 'products': [{'product_id': 'SKU-004', 'zone_id': 'ZONE-A', 'quantity': 100}], 'timestamp': '2026-05-10T12:00:00'},
            {'type': EventType.PRODUCT_SHIPPED , 'products': [{'product_id': 'SKU-004', 'zone_id': 'ZONE-A', 'quantity': 20}] , 'timestamp': '2026-05-10T12:05:00'},
            {'type': EventType.PRODUCT_RECEIVED, 'products': [{'product_id': 'SKU-004', 'zone_id': 'ZONE-A', 'quantity': 50}] , 'timestamp': '2026-05-10T12:02:00'},
        ]

    def random_event(self):
        event = WarehouseEvent()

        event.event_id = self.event_id
        self.event_id += 1

        event.timestamp = self.timestamp.isoformat()
        self.timestamp += timedelta(minutes=1)
        return event

    def create_event(self, scheme):
        event = self.random_event()
        
        if 'event_id' in scheme:
            event.event_id = scheme['event_id']

        if 'timestamp' in scheme:
            event.timestamp = scheme['timestamp']

        if 'type' not in scheme:
            raise f'No type in {scheme}'
        event.event_type = scheme['type']

        if 'products' in scheme:
            event.products.extend([Product(product_id=product['product_id'], zone_id=product['zone_id'], quantity=product['quantity']) for product in scheme['products']])

        if 'order_id' in scheme:
            event.order_id = scheme['order_id']

        return event

    def run(self):
        for event in self.scenario:
            event_pb = self.create_event(event)
            self.producer.send_event(key=event_pb.event_id, event=event_pb)
