import asyncio
import enum
import json
import os
from contextlib import asynccontextmanager
from datetime import datetime, timedelta
from typing import Optional

from fastapi import Depends, FastAPI, HTTPException, Query
from fastapi.security import HTTPBearer, HTTPAuthorizationCredentials
from jose import JWTError, jwt
from passlib.context import CryptContext
from pydantic import BaseModel, ConfigDict
from sqlalchemy import DateTime, Enum, ForeignKey, String, Float, select
from sqlalchemy.ext.asyncio import AsyncSession
from sqlalchemy.orm import Mapped, mapped_column, relationship
from sse_starlette.sse import EventSourceResponse
from fastapi.responses import HTMLResponse

from database import Base, get_db, init_db

# ---------------------- AUTH ----------------------
SECRET_KEY = os.getenv("SECRET_KEY", "supersecret")
ALGORITHM = "HS256"
pwd = CryptContext(schemes=["bcrypt"], deprecated="auto")

def hash_pw(p: str) -> str: return pwd.hash(p)
def verify_pw(plain: str, hashed: str) -> bool: return pwd.verify(plain, hashed)

def make_token(user) -> str:
    payload = {"sub": str(user.id), "role": user.role.value,
               "exp": datetime.utcnow() + timedelta(hours=1)}
    return jwt.encode(payload, SECRET_KEY, algorithm=ALGORITHM)

# ---------------------- MODELS ----------------------
class Role(str, enum.Enum):
    passenger = "passenger"
    driver = "driver"

class OrderStatus(str, enum.Enum):
    created = "created"
    taken = "taken"
    completed = "completed"
    cancelled = "cancelled"

class User(Base):
    __tablename__ = "users"
    id: Mapped[int] = mapped_column(primary_key=True)
    username: Mapped[str] = mapped_column(String, unique=True)
    hashed_password: Mapped[str] = mapped_column(String)
    role: Mapped[Role] = mapped_column(Enum(Role))

class Order(Base):
    __tablename__ = "orders"
    id: Mapped[int] = mapped_column(primary_key=True)
    passenger_id: Mapped[int] = mapped_column(ForeignKey("users.id"))
    driver_id: Mapped[Optional[int]] = mapped_column(ForeignKey("users.id"), nullable=True)
    pickup: Mapped[str] = mapped_column(String)
    dropoff: Mapped[str] = mapped_column(String)
    price: Mapped[float] = mapped_column(Float) # НОВОЕ: Цена заказа
    status: Mapped[OrderStatus] = mapped_column(Enum(OrderStatus), default=OrderStatus.created)
    created_at: Mapped[datetime] = mapped_column(DateTime, default=datetime.utcnow)

    offers: Mapped[list["Offer"]] = relationship(back_populates="order", cascade="all, delete-orphan")

class Offer(Base):
    __tablename__ = "offers"
    id: Mapped[int] = mapped_column(primary_key=True)
    order_id: Mapped[int] = mapped_column(ForeignKey("orders.id"))
    driver_id: Mapped[int] = mapped_column(ForeignKey("users.id"))
    price: Mapped[float] = mapped_column(Float) # НОВОЕ: Цена водителя
    arrival_time: Mapped[str] = mapped_column(String) # НОВОЕ: Время подачи
    created_at: Mapped[datetime] = mapped_column(DateTime, default=datetime.utcnow)

    order: Mapped[Order] = relationship(back_populates="offers")

# ---------------------- SCHEMAS ----------------------
class RegisterIn(BaseModel):
    username: str
    password: str
    role: Role

class LoginIn(BaseModel):
    username: str
    password: str

class UserOut(BaseModel):
    model_config = ConfigDict(from_attributes=True)
    id: int
    username: str
    role: Role

class TokenOut(BaseModel):
    access_token: str
    token_type: str = "bearer"

class OrderIn(BaseModel):
    pickup: str
    dropoff: str
    price: float

class OrderOut(BaseModel):
    model_config = ConfigDict(from_attributes=True)
    id: int
    passenger_id: int
    driver_id: Optional[int]
    pickup: str
    dropoff: str
    price: float
    status: OrderStatus

class OfferIn(BaseModel):
    price: float
    arrival_time: str

class OfferOut(BaseModel):
    model_config = ConfigDict(from_attributes=True)
    id: int
    order_id: int
    driver_id: int
    price: float
    arrival_time: str

class SelectDriverIn(BaseModel):
    driver_id: int

# ---------------------- DEPENDENCIES ----------------------
bearer = HTTPBearer(auto_error=False)

async def current_user(
    creds: Optional[HTTPAuthorizationCredentials] = Depends(bearer),
    token: Optional[str] = Query(None), # Токен для SSE из параметра запроса
    db: AsyncSession = Depends(get_db),
) -> User:
    actual_token = None
    if creds:
        actual_token = creds.credentials
    elif token:
        actual_token = token
    
    if not actual_token:
        raise HTTPException(401, "Not authenticated")
        
    try:
        payload = jwt.decode(actual_token, SECRET_KEY, algorithms=[ALGORITHM])
    except JWTError:
        raise HTTPException(401, "Invalid token")
    user = await db.get(User, int(payload["sub"]))
    if not user:
        raise HTTPException(401, "User not found")
    return user

def role_required(role: Role):
    async def checker(user: User = Depends(current_user)) -> User:
        if user.role != role:
            raise HTTPException(403, "Forbidden")
        return user
    return checker

# ---------------------- SSE ----------------------
class SSEManager:
    def __init__(self):
        self.subs: dict[int, list[asyncio.Queue]] = {}

    def subscribe(self, user_id: int):
        q: asyncio.Queue = asyncio.Queue()
        self.subs.setdefault(user_id, []).append(q)
        return q

    def unsubscribe(self, user_id: int, q: asyncio.Queue):
        if user_id in self.subs and q in self.subs[user_id]:
            self.subs[user_id].remove(q)
            if not self.subs[user_id]:
                del self.subs[user_id]

    async def publish(self, ids: list[int], event: str, data: dict):
        for uid in ids:
            for q in self.subs.get(uid, []):
                await q.put((event, data))

sse = SSEManager()

# ---------------------- APP ----------------------
@asynccontextmanager
async def lifespan(app: FastAPI):
    await init_db()
    yield

app = FastAPI(lifespan=lifespan)

@app.get("/", response_class=HTMLResponse)
async def index():
    # Простая отдача HTML фронтенда
    with open("index.html", "r", encoding="utf-8") as f:
        return f.read()

@app.post("/auth/register", response_model=UserOut, status_code=201)
async def register(data: RegisterIn, db: AsyncSession = Depends(get_db)):
    if await db.scalar(select(User).where(User.username == data.username)):
        raise HTTPException(400, "Username taken")
    user = User(username=data.username, hashed_password=hash_pw(data.password), role=data.role)
    db.add(user)
    await db.commit()
    await db.refresh(user)
    return user

@app.post("/auth/login", response_model=TokenOut)
async def login(data: LoginIn, db: AsyncSession = Depends(get_db)):
    user = await db.scalar(select(User).where(User.username == data.username))
    if not user or not verify_pw(data.password, user.hashed_password):
        raise HTTPException(401, "Invalid credentials")
    return TokenOut(access_token=make_token(user))

@app.get("/auth/me", response_model=UserOut)
async def me(user: User = Depends(current_user)):
    return user

@app.post("/orders", response_model=OrderOut, status_code=201)
async def create_order(
    data: OrderIn,
    user: User = Depends(role_required(Role.passenger)),
    db: AsyncSession = Depends(get_db),
):
    order = Order(passenger_id=user.id, pickup=data.pickup, dropoff=data.dropoff, price=data.price)
    db.add(order)
    await db.commit()
    await db.refresh(order)
    drivers = (await db.scalars(select(User.id).where(User.role == Role.driver))).all()
    await sse.publish(list(drivers), "new_order", {"order_id": order.id, "pickup": order.pickup, "dropoff": order.dropoff, "price": order.price})
    return order

@app.get("/orders/my", response_model=list[OrderOut])
async def my_orders(user: User = Depends(current_user), db: AsyncSession = Depends(get_db)):
    if user.role == Role.passenger:
        orders = (await db.scalars(select(Order).where(Order.passenger_id == user.id))).all()
    else:
        orders = (await db.scalars(select(Order).where(Order.driver_id == user.id))).all()
    return orders

@app.post("/orders/{order_id}/offers", response_model=OfferOut, status_code=201)
async def create_offer(
    order_id: int,
    data: OfferIn,
    user: User = Depends(role_required(Role.driver)),
    db: AsyncSession = Depends(get_db),
):
    order = await db.get(Order, order_id)
    if not order:
        raise HTTPException(404, "Order not found")
    if order.status != OrderStatus.created:
        raise HTTPException(400, "Order not available")
    if await db.scalar(select(Offer).where(Offer.order_id == order_id, Offer.driver_id == user.id)):
        raise HTTPException(409, "Offer already exists")
    
    offer = Offer(order_id=order_id, driver_id=user.id, price=data.price, arrival_time=data.arrival_time)
    db.add(offer)
    await db.commit()
    await db.refresh(offer)
    
    # Уведомляем пассажира о новом отклике
    await sse.publish([order.passenger_id], "new_offer", {"order_id": order.id, "offer_id": offer.id, "price": offer.price})
    return offer

@app.post("/orders/{order_id}/select-driver", response_model=OrderOut)
async def select_driver(
    order_id: int,
    data: SelectDriverIn,
    user: User = Depends(role_required(Role.passenger)),
    db: AsyncSession = Depends(get_db),
):
    order = await db.get(Order, order_id)
    if not order or order.passenger_id != user.id:
        raise HTTPException(403 if order else 404, "Not your order or not found")
    if order.status != OrderStatus.created:
        raise HTTPException(400, "Order not available")
    if not await db.scalar(select(Offer).where(Offer.order_id == order_id, Offer.driver_id == data.driver_id)):
        raise HTTPException(400, "Driver did not offer")
    
    order.driver_id = data.driver_id
    order.status = OrderStatus.taken
    await db.commit()
    await db.refresh(order)
    
    # Уведомляем выбранного водителя и остальных
    drivers = (await db.scalars(select(User.id).where(User.role == Role.driver))).all()
    await sse.publish([data.driver_id], "order_selected", {"order_id": order.id})
    await sse.publish([d for d in drivers if d != data.driver_id], "order_taken", {"order_id": order.id})
    return order

@app.post("/orders/{order_id}/complete", response_model=OrderOut)
async def complete_order(
    order_id: int,
    user: User = Depends(role_required(Role.driver)),
    db: AsyncSession = Depends(get_db),
):
    order = await db.get(Order, order_id)
    if not order or order.driver_id != user.id:
        raise HTTPException(403 if order else 404, "Not your order or not found")
    if order.status != OrderStatus.taken:
        raise HTTPException(400, "Order is not in taken status")
    
    order.status = OrderStatus.completed
    await db.commit()
    await db.refresh(order)
    
    await sse.publish([order.passenger_id], "order_completed", {"order_id": order.id})
    return order

@app.post("/orders/{order_id}/cancel", response_model=OrderOut)
async def cancel_order(
    order_id: int,
    user: User = Depends(role_required(Role.passenger)),
    db: AsyncSession = Depends(get_db),
):
    order = await db.get(Order, order_id)
    if not order or order.passenger_id != user.id:
        raise HTTPException(403 if order else 404, "Not your order or not found")
    if order.status in [OrderStatus.cancelled, OrderStatus.completed]:
        raise HTTPException(400, "Cannot cancel")
    
    order.status = OrderStatus.cancelled
    await db.commit()
    await db.refresh(order)
    return order

# Единый SSE эндпоинт (токен передается в ?token=...)
@app.get("/sse")
async def sse_endpoint(user: User = Depends(current_user)):
    q = sse.subscribe(user.id)
    async def gen():
        try:
            while True:
                event, data = await q.get()
                yield {"event": event, "data": json.dumps(data)}
        finally:
            sse.unsubscribe(user.id, q)
    return EventSourceResponse(gen())