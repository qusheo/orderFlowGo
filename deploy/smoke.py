"""Проверяет реальный обмен REST, gRPC и Kafka в запущенном Docker Compose"""
import json
import time
import urllib.error
import urllib.request

PRODUCTS = "http://localhost:8081/api/products"
ORDERS = "http://localhost:8082/api/orders"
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


def main():
    """Создаёт товар и заказ, проверяет резервирование и освобождение остатка"""
    product = request("POST", PRODUCTS, {"name": "Smoke test book", "price_cents": 25000, "quantity": 10}, 201)
    product_url = PRODUCTS + "/" + product["id"]
    assert request("GET", product_url)["quantity"] == 10
    order = request("POST", ORDERS, {"customer_name": "Smoke test", "items": [{"product_id": product["id"], "quantity": 2}]}, 202)
    assert order["status"] == "PENDING" and order["total_cents"] == 50000
    order_url = ORDERS + "/" + order["id"]
    wait_for(lambda: request("GET", order_url)["status"], "CONFIRMED")
    wait_for(lambda: next(p["quantity"] for p in request("GET", PRODUCTS) if p["id"] == product["id"]), 8)
    wait_for(lambda: request("GET", product_url)["quantity"], 8)
    request("POST", ORDERS, {"customer_name": "Too many", "items": [{"product_id": product["id"], "quantity": 9}]}, 409)
    assert request("POST", order_url + "/cancel")["status"] == "CANCELLED"
    wait_for(lambda: next(p["quantity"] for p in request("GET", PRODUCTS) if p["id"] == product["id"]), 10)
    wait_for(lambda: request("GET", product_url)["quantity"], 10)
    request("POST", order_url + "/cancel")
    assert request("GET", product_url)["quantity"] == 10
    request("DELETE", product_url, expected=204)
    request("GET", product_url, expected=404)
    print("Smoke test passed")


if __name__ == "__main__":
    main()
