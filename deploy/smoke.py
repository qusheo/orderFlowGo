"""Проверяет реальный обмен REST, gRPC и Kafka в запущенном Docker Compose"""
import json
import time
import urllib.error
import urllib.request
from datetime import datetime, timedelta, timezone

PRODUCTS = "http://localhost:8081/api/products"
ORDERS = "http://localhost:8082/api/orders"
PICKUPS = "http://localhost:8084/api/pickup"
TIMEOUT = 45


def request(method, url, data=None, expected=200):
    """Выполняет HTTP-запрос и проверяет код ответа"""
    body = json.dumps(data).encode() if data is not None else None
    req = urllib.request.Request(url, data=body, method=method, headers={"Content-Type": "application/json"})
    try:
        with urllib.request.urlopen(req, timeout=5) as response:
            status, content = response.status, response.read()
    except urllib.error.HTTPError as error:
        status, content = error.code, error.read()
    assert status == expected, (method, url, status, content)
    return json.loads(content) if content else None


def wait_for(check, expected):
    """Ожидает асинхронного результата с ограничением времени"""
    deadline = time.monotonic() + TIMEOUT
    while time.monotonic() < deadline:
        result = check()
        if result == expected:
            return
        time.sleep(0.5)
    raise AssertionError(f"Expected {expected}, got {result}")


def create_product(name, price_cents, quantity):
    product = request("POST", PRODUCTS, {
        "name": name, "price_cents": price_cents, "quantity": quantity,
    }, 201)
    return product["id"]


def wait_for_stock(expected):
    def catalog_stock():
        return {p["id"]: p["quantity"] for p in request("GET", PRODUCTS) if p["id"] in expected}

    wait_for(catalog_stock, expected)
    for product_id, quantity in expected.items():
        url = f"{PRODUCTS}/{product_id}"
        wait_for(lambda: request("GET", url)["quantity"], quantity)


def reserve_order(croissant, baguette, slot_id):
    order = request("POST", ORDERS, {
        "customer_name": "Алексей",
        "pickup_slot_id": slot_id,
        "items": [
            {"product_id": croissant, "quantity": 3},
            {"product_id": baguette, "quantity": 2},
        ],
    }, 202)
    assert order["status"] == "PENDING" and order["total_cents"] == 54000, order
    order_url = f"{ORDERS}/{order['id']}"
    wait_for(lambda: request("GET", order_url)["status"], "CONFIRMED")
    wait_for_stock({croissant: 7, baguette: 6})
    return order_url


def create_slot():
    # Следующий интервал после всех будущих доступных интервалов для повторного запуска.
    start = datetime.now(timezone.utc) + timedelta(days=1)
    for slot in request("GET", PICKUPS + "/slots"):
        start = max(start, datetime.fromisoformat(slot["end_at"].replace("Z", "+00:00")))
    # Заполненные интервалы отсутствуют в списке: при пересечении сдвигаемся на 30 минут.
    for _ in range(100):
        try:
            return request("POST", PICKUPS + "/slots", {
                "start_at": start.isoformat(),
                "end_at": (start + timedelta(minutes=30)).isoformat(),
                "capacity": 1,
            }, 201)["id"]
        except AssertionError as error:
            if error.args[0][2] != 409:
                raise
            start += timedelta(minutes=30)
    raise AssertionError("Cannot find a free interval for smoke test")


def wait_for_slot(slot_id, available):
    wait_for(lambda: request("GET", f"{PICKUPS}/slots/{slot_id}")["available"], available)


def complete_order(order_url):
    complete_url = f"{PICKUPS}/orders/{order_url.rsplit('/', 1)[1]}/complete"
    # CONFIRMED в Order DB может появиться раньше доставки order.confirmed в Pickup.
    deadline = time.monotonic() + TIMEOUT
    while True:
        try:
            completed = request("POST", complete_url)
            break
        except AssertionError as error:
            if error.args[0][2] != 409 or time.monotonic() >= deadline:
                raise
            time.sleep(0.5)
    assert completed["status"] == "COMPLETED" and completed["completed_at"], completed
    assert request("POST", complete_url) == completed
    wait_for(lambda: request("GET", order_url)["status"], "COMPLETED")


def main():
    croissant = create_product("Круассан", 12000, 10)
    baguette = create_product("Багет", 9000, 8)
    initial_stock = {croissant: 10, baguette: 8}
    slot_id = create_slot()
    wait_for_stock(initial_stock)

    order_url = reserve_order(croissant, baguette, slot_id)
    wait_for_slot(slot_id, 0)
    assert all(slot["id"] != slot_id for slot in request("GET", PICKUPS + "/slots"))
    request("POST", ORDERS, {
        "customer_name": "Ирина", "pickup_slot_id": slot_id,
        "items": [{"product_id": baguette, "quantity": 7}],
    }, 409)
    request("POST", ORDERS, {
        "customer_name": "Ирина", "pickup_slot_id": slot_id,
        "items": [{"product_id": baguette, "quantity": 1}],
    }, 409)
    assert request("POST", order_url + "/cancel")["status"] == "CANCELLED"
    wait_for_stock(initial_stock)
    wait_for_slot(slot_id, 1)
    assert request("POST", order_url + "/cancel")["status"] == "CANCELLED"
    wait_for_stock(initial_stock)

    request("POST", f"{PICKUPS}/orders/{order_url.rsplit('/', 1)[1]}/complete", expected=409)
    pickup_url = reserve_order(croissant, baguette, slot_id)
    complete_order(pickup_url)
    request("POST", pickup_url + "/cancel", expected=409)
    wait_for_slot(slot_id, 0)
    wait_for_stock({croissant: 7, baguette: 6})

    for product_id in initial_stock:
        url = f"{PRODUCTS}/{product_id}"
        request("DELETE", url, expected=204)
        request("GET", url, expected=404)
    print("Smoke test passed")


if __name__ == "__main__":
    main()
