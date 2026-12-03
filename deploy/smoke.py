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


def reserve_order(croissant, baguette):
    order = request("POST", ORDERS, {
        "customer_name": "Алексей",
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


def main():
    croissant = create_product("Круассан", 12000, 10)
    baguette = create_product("Багет", 9000, 8)
    initial_stock = {croissant: 10, baguette: 8}
    wait_for_stock(initial_stock)

    order_url = reserve_order(croissant, baguette)
    request("POST", ORDERS, {
        "customer_name": "Ирина", "items": [{"product_id": baguette, "quantity": 7}],
    }, 409)
    assert request("POST", order_url + "/cancel")["status"] == "CANCELLED"
    wait_for_stock(initial_stock)
    assert request("POST", order_url + "/cancel")["status"] == "CANCELLED"
    wait_for_stock(initial_stock)

    request("POST", order_url + "/complete", expected=409)
    pickup_url = reserve_order(croissant, baguette)
    completed = request("POST", pickup_url + "/complete")
    assert completed["status"] == "COMPLETED", completed
    assert request("POST", pickup_url + "/complete") == completed
    request("POST", pickup_url + "/cancel", expected=409)
    assert request("GET", pickup_url) == completed
    wait_for_stock({croissant: 7, baguette: 6})

    for product_id in initial_stock:
        url = f"{PRODUCTS}/{product_id}"
        request("DELETE", url, expected=204)
        request("GET", url, expected=404)
    print("Smoke test passed")


if __name__ == "__main__":
    main()
