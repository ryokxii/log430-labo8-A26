"""
Handler: Payment Created
SPDX-License-Identifier: LGPL-3.0-or-later
Auteurs : Gabriel C. Ullmann, Fabio Petrillo, 2025
"""
from typing import Dict, Any
import config
from db import get_redis_conn
from event_management.base_handler import EventHandler
from orders.commands.order_event_producer import OrderEventProducer
from orders.commands.write_order import modify_order

class PaymentCreatedHandler(EventHandler):
    """Handles PaymentCreated events"""

    def __init__(self):
        self.order_producer = OrderEventProducer()
        super().__init__()

    def get_event_type(self) -> str:
        """Get event type name"""
        return "PaymentCreated"

    def handle(self, event_data: Dict[str, Any]) -> None:
        """Execute every time the event is published"""
        # La transaction de paiement a été créée, alors mettez la commande à jour avec le payment_id et le payment_link.
        try:
            payment_id = event_data.get('payment_id')
            if payment_id is None:
                raise ValueError("L'événement PaymentCreated ne contient pas de payment_id.")

            # update MySQL (la commande n'est pas encore payée : is_paid reste inchangé)
            update_succeeded = modify_order(event_data['order_id'], None, payment_id)
            if not update_succeeded:
                raise Exception(f"La mise à jour de la commande {event_data['order_id']} avec le paiement {payment_id} a échoué.")

            # update Redis, pour garder le modèle de lecture (Queries) à jour
            payment_link = f"http://api-gateway:8080/payments-api/payments/process/{payment_id}"
            get_redis_conn().hset(f"order:{event_data['order_id']}", "payment_link", payment_link)
            event_data['payment_link'] = payment_link

            # Si l'operation a réussi, déclenchez SagaCompleted.
            event_data['event'] = "SagaCompleted"
            self.logger.debug(f"payment_link={event_data['payment_link']}")
        except Exception as e:
            # Si l'operation a échoué, déclenchez PaymentCreationFailed pour compenser les étapes précédentes.
            self.logger.error(f"La mise à jour de la commande après la création du paiement a échoué : {e}")
            event_data['event'] = "PaymentCreationFailed"
            event_data['error'] = str(e)
        finally:
            OrderEventProducer().get_instance().send(config.KAFKA_TOPIC, value=event_data)
