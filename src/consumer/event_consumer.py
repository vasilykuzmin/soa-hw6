from cassandra.cluster import Cluster, BatchStatement
from cassandra.query import SimpleStatement, PreparedStatement, BatchType
from cassandra import ConsistencyLevel
import logging
import traceback
from datetime import datetime

from warehouse_events_pb2 import WarehouseEvent, EventType, Product

logger = logging.getLogger(__name__)


def find_product(event, product_id, zone_id):
    for product in event.products:
        if product.product_id == product_id and product.zone_id == zone_id:
            return product
    return None


class EventConsumer:
    def __init__(self, address, port, keyspace):
        self.cluster = Cluster([address], port=port)
        self.keyspace = keyspace


    def invalid_message(self, event, e):
        logger.error(f'Invalid message: {event}, error: {e}, {traceback.format_exc()}')


    def consume(self, event):
        try:
            logger.debug(f"Consuming event")
            session = self.cluster.connect()
            session.set_keyspace(self.keyspace)
            logger.debug(f"Created session")

            rows = session.execute(SimpleStatement(f"SELECT event_id FROM processed_events WHERE event_id = %s", consistency_level=ConsistencyLevel.ONE), \
                                                        [event.event_id])
            assert not rows
            logger.debug(f"Checked duplicate event")

            products = [(product.product_id, product.zone_id,) for product in event.products]
            products_for_orders = []
            if event.event_type == EventType.ORDER_COMPLETED:
                rows = session.execute(SimpleStatement(f"SELECT product_id, zone_id, quantity FROM orders_to_products WHERE order_id = %s", consistency_level=ConsistencyLevel.ONE), \
                                            [event.order_id])
                assert rows # checks that there actually is an order
                products_for_orders = [(row.product_id, row.zone_id, row.quantity) for row in rows]
                products = [(row[0], row[1]) for row in products_for_orders]

            selected_products = []
            products_to_insert = []
            for product in products:
                rows = session.execute(SimpleStatement(f"SELECT product_id, zone_id, available, update_time, reserved FROM inventory_by_product WHERE product_id = %s AND zone_id = %s", consistency_level=ConsistencyLevel.ONE), \
                                                            [*product])
                if event.event_type == EventType.PRODUCT_RECEIVED or event.event_type == EventType.INVENTORY_COUNTED or (event.event_type == EventType.PRODUCT_MOVED and product == (event.products[1].product_id, event.products[1].zone_id)):
                    if not rows:
                        products_to_insert.append(product)
                else:
                    assert rows

                selected_products += list(rows)

            if len(selected_products):
                last_update_time = max([product.update_time.isoformat() for product in selected_products])
                assert last_update_time < event.timestamp

            batch = BatchStatement(consistency_level=ConsistencyLevel.QUORUM, batch_type=BatchType.LOGGED)

            insert_event = session.prepare(f"""
                INSERT INTO processed_events(event_id)
                VALUES (?) 
            """)
            insert_product = session.prepare(f"""
                INSERT INTO inventory_by_product(product_id, zone_id, available, reserved, update_time)
                VALUES (?, ?, ?, ?, ?) 
            """)
            insert_zone = session.prepare(f"""
                INSERT INTO inventory_by_zone(product_id, zone_id, available, reserved, update_time)
                VALUES (?, ?, ?, ?, ?) 
            """)
            insert_order = session.prepare(f"""
                INSERT INTO orders(order_id, status, update_time)
                VALUES (?, ?, ?) 
            """)
            insert_orders_to_products = session.prepare(f"""
                INSERT INTO orders_to_products(order_id, product_id, zone_id, quantity)
                VALUES (?, ?, ?, ?) 
            """)
            update_product = session.prepare(f"""
                UPDATE inventory_by_product
                SET available = ?, reserved = ?, update_time = ?
                WHERE product_id = ? AND zone_id = ?
            """)
            update_zone = session.prepare(f"""
                UPDATE inventory_by_zone
                SET available = ?, reserved = ?, update_time = ?
                WHERE product_id = ? AND zone_id = ?
            """)

            batch.add(insert_event.bind((event.event_id,)))

            for product in products_to_insert:
                quantity = None
                for product_ in event.products:
                    if (product_.product_id, product_.zone_id) == product:
                        quantity = product_.quantity
                batch.add(insert_product.bind((*product, quantity, 0, datetime.fromisoformat(event.timestamp))))
                batch.add(insert_zone.bind((*product, quantity, 0, datetime.fromisoformat(event.timestamp))))

            for product in selected_products:
                skip = False
                for product_ in products_to_insert:
                    if (product.product_id, product.zone_id) == product_:
                        skip = True
                        break
                if skip:
                    continue

                quantity = None
                for product_ in event.products:
                    if product_.product_id == product.product_id and product_.zone_id == product.zone_id:
                        quantity = product_.quantity
                for product_ in products_for_orders:
                    if product_[0] == product.product_id and product_[1] == product.zone_id:
                        quantity = product_[2]

                if event.event_type == EventType.PRODUCT_RECEIVED:
                    batch.add(update_product.bind((product.available + quantity, product.reserved, datetime.fromisoformat(event.timestamp), product.product_id, product.zone_id)))
                    batch.add(update_zone.bind((product.available + quantity, product.reserved, datetime.fromisoformat(event.timestamp), product.product_id, product.zone_id)))
                elif event.event_type == EventType.PRODUCT_SHIPPED:
                    batch.add(update_product.bind((product.available - quantity, product.reserved, datetime.fromisoformat(event.timestamp), product.product_id, product.zone_id)))
                    batch.add(update_zone.bind((product.available - quantity, product.reserved, datetime.fromisoformat(event.timestamp), product.product_id, product.zone_id)))
                elif event.event_type == EventType.PRODUCT_MOVED:
                    sign = -1 if product.zone_id == event.products[0].zone_id else +1
                    batch.add(update_product.bind((product.available + sign * quantity, product.reserved, datetime.fromisoformat(event.timestamp), product.product_id, product.zone_id)))
                    batch.add(update_zone.bind((product.available + sign * quantity, product.reserved, datetime.fromisoformat(event.timestamp), product.product_id, product.zone_id)))
                elif event.event_type == EventType.PRODUCT_RESERVED:
                    batch.add(update_product.bind((product.available - quantity, product.reserved + quantity, datetime.fromisoformat(event.timestamp), product.product_id, product.zone_id)))
                    batch.add(update_zone.bind((product.available - quantity, product.reserved + quantity, datetime.fromisoformat(event.timestamp), product.product_id, product.zone_id)))
                elif event.event_type == EventType.PRODUCT_RELEASED:
                    batch.add(update_product.bind((product.available + quantity, product.reserved - quantity, datetime.fromisoformat(event.timestamp), product.product_id, product.zone_id)))
                    batch.add(update_zone.bind((product.available + quantity, product.reserved - quantity, datetime.fromisoformat(event.timestamp), product.product_id, product.zone_id)))
                elif event.event_type == EventType.INVENTORY_COUNTED:
                    batch.add(update_product.bind((quantity, product.reserved, datetime.fromisoformat(event.timestamp), product.product_id, product.zone_id)))
                    batch.add(update_zone.bind((quantity, product.reserved, datetime.fromisoformat(event.timestamp), product.product_id, product.zone_id)))
                elif event.event_type == EventType.ORDER_CREATED:
                    batch.add(insert_orders_to_products.bind((event.order_id, product.product_id, product.zone_id, quantity)))
                    batch.add(update_product.bind((product.available - quantity, product.reserved + quantity, datetime.fromisoformat(event.timestamp), product.product_id, product.zone_id)))
                    batch.add(update_zone.bind((product.available - quantity, product.reserved + quantity, datetime.fromisoformat(event.timestamp), product.product_id, product.zone_id)))
                elif event.event_type == EventType.ORDER_COMPLETED:
                    batch.add(update_product.bind((product.available, product.reserved - quantity, datetime.fromisoformat(event.timestamp), product.product_id, product.zone_id)))
                    batch.add(update_zone.bind((product.available, product.reserved - quantity, datetime.fromisoformat(event.timestamp), product.product_id, product.zone_id)))
            
            if event.event_type == EventType.ORDER_CREATED:
                batch.add(insert_order.bind((event.order_id, 'CREATED', datetime.fromisoformat(event.timestamp))))
            elif event.event_type == EventType.ORDER_COMPLETED:
                batch.add(insert_order.bind((event.order_id, 'COMPLETED', datetime.fromisoformat(event.timestamp))))

            session.execute(batch)

        except Exception as e:
            self.invalid_message(event, e)
            return

        

        

        



