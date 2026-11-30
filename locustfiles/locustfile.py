"""
Locustfile for load testing the order creation saga (store_manager.py)
SPDX - License - Identifier: LGPL - 3.0 - or -later
Auteurs : Gabriel C. Ullmann, Fabio Petrillo, 2025
"""
import random
from locust import HttpUser, task, between

USER_IDS = [1, 2, 3]
PRODUCT_IDS = [1, 2, 3, 4]
MAX_QUANTITY = 2


class OrderSagaUser(HttpUser):
    # Temps d'attente entre les requêtes (1-3 secondes)
    wait_time = between(1, 3)

    @task
    def create_order(self):
        """Crée une commande : déclenche la saga (OrderCreated -> StockDecreased -> PaymentCreated -> SagaCompleted)"""
        payload = {
            "user_id": random.choice(USER_IDS),
            "items": [
                {
                    "product_id": random.choice(PRODUCT_IDS),
                    "quantity": random.randint(1, MAX_QUANTITY)
                }
            ]
        }
        with self.client.post("/orders", json=payload, catch_response=True) as response:
            if response.status_code != 201 and response.status_code != 200:
                response.failure(f"HTTP {response.status_code} : {response.text}")
            elif "order_id" not in (response.json() or {}):
                response.failure(f"Réponse sans order_id : {response.text}")
            else:
                response.success()
