import asyncio
import pytest
import threading
import time


async def register(c, u, p, r):
    resp = await c.post("/auth/register", json={"username": u, "password": p, "role": r})
    assert resp.status_code == 201, resp.text
    return resp.json()


async def token(c, u, p):
    resp = await c.post("/auth/login", json={"username": u, "password": p})
    assert resp.status_code == 200, resp.text
    return resp.json()["access_token"]


def h(t):
    return {"Authorization": f"Bearer {t}"}


@pytest.mark.asyncio
async def test_01_register(client):
    p = await register(client, "p1", "pw", "passenger")
    d = await register(client, "d1", "pw", "driver")
    assert p["role"] == "passenger" and d["role"] == "driver"


@pytest.mark.asyncio
async def test_02_login(client):
    await register(client, "p2", "correct", "passenger")
    good = await client.post("/auth/login", json={"username": "p2", "password": "correct"})
    bad = await client.post("/auth/login", json={"username": "p2", "password": "wrong"})
    assert good.status_code == 200 and "access_token" in good.json()
    assert bad.status_code == 401


@pytest.mark.asyncio
async def test_03_create_order(client):
    await register(client, "p3", "pw", "passenger")
    t = await token(client, "p3", "pw")
    r = await client.post("/orders", json={"pickup": "A", "dropoff": "B"}, headers=h(t))
    assert r.status_code == 201 and r.json()["status"] == "created"


@pytest.mark.asyncio
async def test_04_driver_cannot_create_order(client):
    await register(client, "d4", "pw", "driver")
    t = await token(client, "d4", "pw")
    r = await client.post("/orders", json={"pickup": "A", "dropoff": "B"}, headers=h(t))
    assert r.status_code == 403


@pytest.mark.asyncio
async def test_05_driver_offer(client):
    await register(client, "p5", "pw", "passenger")
    await register(client, "d5", "pw", "driver")
    pt, dt = await token(client, "p5", "pw"), await token(client, "d5", "pw")
    o = (await client.post("/orders", json={"pickup": "A", "dropoff": "B"}, headers=h(pt))).json()
    r = await client.post(f"/orders/{o['id']}/offers", headers=h(dt))
    assert r.status_code == 201 and r.json()["order_id"] == o["id"]


@pytest.mark.asyncio
async def test_06_duplicate_offer(client):
    await register(client, "p6", "pw", "passenger")
    await register(client, "d6", "pw", "driver")
    pt, dt = await token(client, "p6", "pw"), await token(client, "d6", "pw")
    o = (await client.post("/orders", json={"pickup": "A", "dropoff": "B"}, headers=h(pt))).json()
    await client.post(f"/orders/{o['id']}/offers", headers=h(dt))
    r = await client.post(f"/orders/{o['id']}/offers", headers=h(dt))
    assert r.status_code == 409


@pytest.mark.asyncio
async def test_07_passenger_cannot_offer(client):
    await register(client, "p7", "pw", "passenger")
    pt = await token(client, "p7", "pw")
    o = (await client.post("/orders", json={"pickup": "A", "dropoff": "B"}, headers=h(pt))).json()
    r = await client.post(f"/orders/{o['id']}/offers", headers=h(pt))
    assert r.status_code == 403


# ---------- 8. SSE (синхронный клиент) ----------
def test_08_sse_new_order(sync_client):
    sync_client.post("/auth/register", json={"username": "p8", "password": "pw", "role": "passenger"})
    sync_client.post("/auth/register", json={"username": "d8", "password": "pw", "role": "driver"})
    pt = sync_client.post("/auth/login", json={"username": "p8", "password": "pw"}).json()["access_token"]
    dt = sync_client.post("/auth/login", json={"username": "d8", "password": "pw"}).json()["access_token"]

    got = {}
    def listen():
        with sync_client.stream("GET", "/sse/driver", headers=h(dt)) as resp:
            assert resp.status_code == 200
            for line in resp.iter_lines():
                if line.startswith("data:"):
                    got["d"] = line
                    return

    t = threading.Thread(target=listen, daemon=True)
    t.start()
    time.sleep(0.5) # ждем подключения

    sync_client.post("/orders", json={"pickup": "A", "dropoff": "B"}, headers=h(pt))
    t.join(timeout=5)
    assert "order_id" in got.get("d", "")


@pytest.mark.asyncio
async def test_09_select_driver(client):
    await register(client, "p9", "pw", "passenger")
    await register(client, "d9", "pw", "driver")
    pt, dt = await token(client, "p9", "pw"), await token(client, "d9", "pw")
    o = (await client.post("/orders", json={"pickup": "A", "dropoff": "B"}, headers=h(pt))).json()
    await client.post(f"/orders/{o['id']}/offers", headers=h(dt))
    driver_id = (await client.get("/auth/me", headers=h(dt))).json()["id"]
    r = await client.post(f"/orders/{o['id']}/select-driver",
                          json={"driver_id": driver_id}, headers=h(pt))
    assert r.status_code == 200
    assert r.json()["driver_id"] == driver_id and r.json()["status"] == "taken"


# ---------- 10. SSE (синхронный клиент) ----------
def test_10_sse_order_taken(sync_client):
    sync_client.post("/auth/register", json={"username": "p10", "password": "pw", "role": "passenger"})
    sync_client.post("/auth/register", json={"username": "d10a", "password": "pw", "role": "driver"})
    sync_client.post("/auth/register", json={"username": "d10b", "password": "pw", "role": "driver"})
    
    pt = sync_client.post("/auth/login", json={"username": "p10", "password": "pw"}).json()["access_token"]
    d1 = sync_client.post("/auth/login", json={"username": "d10a", "password": "pw"}).json()["access_token"]
    d2 = sync_client.post("/auth/login", json={"username": "d10b", "password": "pw"}).json()["access_token"]

    o = sync_client.post("/orders", json={"pickup": "A", "dropoff": "B"}, headers=h(pt)).json()
    sync_client.post(f"/orders/{o['id']}/offers", headers=h(d1))
    sync_client.post(f"/orders/{o['id']}/offers", headers=h(d2))
    d1_id = sync_client.get("/auth/me", headers=h(d1)).json()["id"]

    got = {}
    def listen():
        with sync_client.stream("GET", "/sse/driver", headers=h(d2)) as resp:
            for line in resp.iter_lines():
                if line.startswith("data:"):
                    got["d"] = line
                    return

    t = threading.Thread(target=listen, daemon=True)
    t.start()
    time.sleep(0.5)

    sync_client.post(f"/orders/{o['id']}/select-driver", json={"driver_id": d1_id}, headers=h(pt))
    t.join(timeout=5)
    assert "order_id" in got.get("d", "")


@pytest.mark.asyncio
async def test_11_cancel_order(client):
    await register(client, "p11", "pw", "passenger")
    await register(client, "d11", "pw", "driver")
    pt, dt = await token(client, "p11", "pw"), await token(client, "d11", "pw")
    o = (await client.post("/orders", json={"pickup": "A", "dropoff": "B"}, headers=h(pt))).json()
    r = await client.post(f"/orders/{o['id']}/cancel", headers=h(pt))
    assert r.status_code == 200 and r.json()["status"] == "cancelled"
    r2 = await client.post(f"/orders/{o['id']}/offers", headers=h(dt))
    assert r2.status_code == 400