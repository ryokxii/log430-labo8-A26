"""
Outbox processor
SPDX-License-Identifier: LGPL-3.0-or-later
Auteurs : Gabriel C. Ullmann, Fabio Petrillo, 2025
"""
from datetime import datetime
import requests
import config
from db import get_sqlalchemy_session, get_redis_conn
from logger import Logger
from orders.commands.order_event_producer import OrderEventProducer
from orders.commands.write_order import modify_order
from payments.models.outbox import Outbox

PAYMENTS_TIMEOUT_SECONDS = 5

class OutboxProcessor():
    """Process items in the outbox"""
    
    def __init__(self):
        """Constructor method"""
        self.logger = Logger.get_instance("OutboxProcessor")

    def run(self, outbox_item=None):
        """ 
        Run the processor. If you pass an item to it, the processor will process it right away.
        Otherwise, it will try to fetch all pending items from the database and process them.
        If processing is successful, the processor will update the payment_id in every item, effectively marking it as processed.
        """
        self.logger.debug("Start run")
        if outbox_item:
            self.logger.debug("item informed")
            event_data = self._get_event_data(outbox_item)
            self._process_outbox_item(event_data, outbox_item)
        else:
            self.logger.debug("no item informed")
            session = get_sqlalchemy_session()
            outbox_items = session.query(Outbox).filter(Outbox.payment_id.is_(None)).all()
            for outbox_item in outbox_items:
                event_data = self._get_event_data(outbox_item)
                self._process_outbox_item(event_data, outbox_item)
            if not outbox_items:
                self.logger.info("No outbox items to process.")
            else:
                self.logger.info(f"{len(outbox_items)} outbox items processed.")
            session.close()

    def _process_outbox_item(self, event_data, outbox_item):
        """Processes a single outbox item and changes the saga state based on result"""
        session = get_sqlalchemy_session()
        event_data['event'] = "PaymentCreated"
        try:       
            payment_response = self._request_payment_transaction(outbox_item)
            if payment_response.ok:
                data = payment_response.json() 
                order = session.query(Outbox).filter(Outbox.order_id == outbox_item.order_id).first()
                order.payment_id = data['payment_id']
                session.commit()
                # update MySQL : la commande reçoit son payment_link, mais elle n'est pas encore payée (is_paid inchangé)
                update_succeeded = modify_order(event_data["order_id"], None, order.payment_id)
                if not update_succeeded:
                    raise Exception(f"Erreur : la mise à jour de la commande après la génération du paiement a échoué.")
                payment_link = f"http://api-gateway:8080/payments-api/payments/process/{order.payment_id}"
                event_data["payment_id"] = order.payment_id
                event_data["payment_link"] = payment_link

                # update Redis, pour garder le modèle de lecture (Queries) synchronisé avec MySQL
                r = get_redis_conn()
                redis_order = r.hgetall(f"order:{event_data['order_id']}")
                redis_order['payment_link'] = payment_link
                r.hset(f"order:{event_data['order_id']}", mapping=redis_order)
            else:
                text = payment_response.json() 
                raise Exception(f"Error {payment_response.status_code} : {text}")
        except Exception as e:
            session.rollback()
            self.logger.debug("La création d'une transaction de paiement a échoué (2) : " + str(e))
            event_data['event'] = "PaymentCreationFailed"
            event_data['error'] = str(e)
        finally:
            session.close()
            OrderEventProducer().get_instance().send(config.KAFKA_TOPIC, value=event_data)

    def _request_payment_transaction(self, outbox_item):
        """Request payment transaction to Payments API"""
        order_data = {
            "user_id": outbox_item.user_id,
            "order_id": outbox_item.order_id,
            "total_amount": outbox_item.total_amount
        }
        payment_response = requests.post('http://api-gateway:8080/payments-api/payments',
            json=order_data,
            headers={'Content-Type': 'application/json'},
            timeout=PAYMENTS_TIMEOUT_SECONDS
        )
        return payment_response
      
    def _get_event_data(self, outbox_item):
        return {
            "user_id": outbox_item.user_id,
            "order_id": outbox_item.order_id,
            "total_amount": outbox_item.total_amount,
            "order_items": outbox_item.order_items,
            'is_paid': False,
            'payment_link': 'no-link',
            'datetime': str(datetime.now())
        }
