import pytest
from httpx import AsyncClient, ASGITransport
from app import app

@pytest.mark.asyncio
async def test_main_page():
    async with AsyncClient(transport=ASGITransport(app=app), base_url="http://test") as client:
        response = await client.get("/")
        assert response.status_code == 200
        assert "Сервис заказа поездок" in response.text

@pytest.mark.asyncio
async def test_register_and_login():
    async with AsyncClient(transport=ASGITransport(app=app), base_url="http://test") as client:
        # Регистрация
        r1 = await client.post("/auth/register", json={"username": "testuser", "password": "pw", "role": "passenger"})
        assert r1.status_code == 201
        
        # Логин
        r2 = await client.post("/auth/login", json={"username": "testuser", "password": "pw"})
        assert r2.status_code == 200
        assert "access_token" in r2.json()