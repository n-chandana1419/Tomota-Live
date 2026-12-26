from enum import Enum
from typing import Any
from pydantic import BaseModel, Field, field_validator


class UserRole(str, Enum):
    CUSTOMER = "customer"
    RESTAURANT = "restaurant"
    RIDER = "rider"
    ADMIN = "admin"


class OrderStatus(str, Enum):
    PLACED = "PLACED"
    ACCEPTED = "ACCEPTED"
    READY = "READY"
    PICKED_UP = "PICKED_UP"
    DELIVERED = "DELIVERED"
    CANCELLED = "CANCELLED"


class PaymentStatus(str, Enum):
    PENDING = "PENDING"
    PAID = "PAID"
    FAILED = "FAILED"
    REFUNDED = "REFUNDED"


class RegisterReq(BaseModel):
    email: str = Field(min_length=5, max_length=128)
    password: str = Field(min_length=6, max_length=128)
    name: str = Field(default="", max_length=100)
    role: UserRole = UserRole.CUSTOMER
    capacity: int = Field(default=2, ge=1, le=10)

    @field_validator("email")
    @classmethod
    def validate_email(cls, v: str) -> str:
        cleaned = v.strip().lower()
        if "@" not in cleaned or "." not in cleaned.split("@")[-1]:
            raise ValueError("Invalid email address")
        return cleaned


class LoginReq(BaseModel):
    email: str = Field(min_length=5, max_length=128)
    password: str = Field(min_length=1, max_length=128)


class TokenResponse(BaseModel):
    access_token: str
    token_type: str = "bearer"
    actor_id: str
    role: str
    capacity: int


class OrderItem(BaseModel):
    name: str = Field(min_length=1, max_length=120)
    qty: int = Field(default=1, ge=1, le=50)
    price: float = Field(gt=0, le=100000)


class CreateOrderReq(BaseModel):
    restaurant_id: str = Field(min_length=1, max_length=64)
    total: float = Field(gt=0, le=1000000)
    pickup_lat: float = Field(default=17.4486, ge=-90.0, le=90.0)
    pickup_lng: float = Field(default=78.3908, ge=-180.0, le=180.0)
    dropoff_lat: float = Field(default=17.4400, ge=-90.0, le=90.0)
    dropoff_lng: float = Field(default=78.3800, ge=-180.0, le=180.0)
    items: list[OrderItem] = Field(default_factory=list, max_length=50)


class StatusReq(BaseModel):
    status: OrderStatus
    reason: str | None = Field(default=None, max_length=256)


class LocationReq(BaseModel):
    lat: float = Field(ge=-90.0, le=90.0)
    lng: float = Field(ge=-180.0, le=180.0)
    speed_kmh: float | None = Field(default=None, ge=0.0, le=150.0)
    heading: float | None = Field(default=None, ge=0.0, le=360.0)
    accuracy_m: float | None = Field(default=None, ge=0.0, le=5000.0)
    client_ts: float | None = Field(default=None, gt=0)


class NearLocation(BaseModel):
    lat: float = Field(ge=-90.0, le=90.0)
    lng: float = Field(ge=-180.0, le=180.0)


class EvalActorsReq(BaseModel):
    riders: int = Field(ge=1, le=300)
    restaurants: int = Field(ge=1, le=50)
    customers: int = Field(ge=1, le=300)
    near: NearLocation
    rider_capacity: int = Field(default=2, ge=1, le=10)


class SupportReq(BaseModel):
    order_id: str = Field(min_length=1, max_length=64)
    question: str = Field(min_length=1, max_length=1000)


class ErrorDetail(BaseModel):
    code: str
    message: str
    details: Any = None
    request_id: str | None = None


class ErrorEnvelope(BaseModel):
    error: ErrorDetail
