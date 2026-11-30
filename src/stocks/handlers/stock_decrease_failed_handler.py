"""
Handler: Stock Decrease Failed
SPDX-License-Identifier: LGPL-3.0-or-later
Auteurs : Gabriel C. Ullmann, Fabio Petrillo, 2025
"""
from typing import Dict, Any
import config
from event_management.base_handler import EventHandler
from orders.commands.order_event_producer import OrderEventProducer
from orders.commands.write_order import delete_order


class StockDecreaseFailedHandler(EventHandler):
    """Handles StockDecreaseFailed events"""

    def __init__(self):
        self.order_producer = OrderEventProducer()
        super().__init__()

    def get_event_type(self) -> str:
        """Get event type name"""
        return "StockDecreaseFailed"

    def handle(self, event_data: Dict[str, Any]) -> None:
        """Execute every time the event is published"""
        # La mise à jour du stock a échoué, alors compensez la création de la commande en l'annulant.
        try:
            delete_order(event_data['order_id'])
            # Si l'operation a réussi, déclenchez OrderCancelled.
            event_data['event'] = "OrderCancelled"
        except Exception as e:
            # Si l'operation a échoué, il n'y a pas d'autre étape à compenser : terminez la saga en signalant l'erreur.
            self.logger.error(f"L'annulation de la commande {event_data['order_id']} a échoué : {e}")
            event_data['event'] = "SagaCompleted"
            event_data['error'] = str(e)
        finally:
            OrderEventProducer().get_instance().send(config.KAFKA_TOPIC, value=event_data)
