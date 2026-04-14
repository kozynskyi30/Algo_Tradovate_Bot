from __future__ import annotations

from datetime import datetime
from typing import Any, Literal, Optional

from pydantic import BaseModel, Field


class AccessTokenRequest(BaseModel):
    name: str
    password: str
    appId: str
    appVersion: str
    deviceId: str
    cid: int
    sec: str


class AccessTokenResponse(BaseModel):
    accessToken: str = ""
    mdAccessToken: str = ""
    expirationTime: Optional[str] = None
    userId: Optional[int] = None
    name: Optional[str] = None
    errorText: Optional[str] = None
    p_ticket: Optional[str] = Field(None, alias="p-ticket")

    model_config = {"populate_by_name": True}


class Account(BaseModel):
    id: int
    name: str
    userId: int
    accountType: str = ""
    active: bool = True
    autoLiqProfileId: Optional[int] = None
    legalStatus: Optional[str] = None
    marginAccountType: Optional[str] = None
    riskCategoryId: Optional[int] = None


class Contract(BaseModel):
    id: int
    name: str
    contractMaturityId: Optional[int] = None
    currencyId: Optional[int] = None
    productId: Optional[int] = None
    expirationDate: Optional[str] = None
    isFront: Optional[bool] = None
    tickSize: Optional[float] = None
    tickValue: Optional[float] = None


class PlaceOrderRequest(BaseModel):
    accountSpec: str
    accountId: int
    action: Literal["Buy", "Sell"]
    symbol: str
    orderQty: int
    orderType: Literal["Market", "Limit", "Stop", "StopLimit", "MIT", "LIT"]
    price: Optional[float] = None
    stopPrice: Optional[float] = None
    timeInForce: str = "Day"
    isAutomated: bool = True


class OrderResponse(BaseModel):
    orderId: Optional[int] = None
    orderStatus: Optional[str] = None
    failureReason: Optional[str] = None
    errorText: Optional[str] = None

    # The API sometimes wraps the response
    model_config = {"extra": "allow"}


class Quote(BaseModel):
    contractId: int
    entries: Optional[dict[str, Any]] = None
    # Flattened convenience fields (populated by WS client)
    symbol: str = ""
    timestamp: Optional[str] = None
    bidPrice: Optional[float] = None
    askPrice: Optional[float] = None
    bidSize: Optional[int] = None
    askSize: Optional[int] = None
    lastPrice: Optional[float] = None

    @property
    def mid_price(self) -> Optional[float]:
        if self.bidPrice is not None and self.askPrice is not None:
            return (self.bidPrice + self.askPrice) / 2
        return self.lastPrice


class Bar(BaseModel):
    symbol: str
    timestamp: str
    open: float
    high: float
    low: float
    close: float
    volume: int = 0


class Fill(BaseModel):
    orderId: int
    contractId: Optional[int] = None
    symbol: str = ""
    action: str = ""
    qty: int = 0
    price: float = 0.0
    timestamp: Optional[str] = None

    model_config = {"extra": "allow"}
