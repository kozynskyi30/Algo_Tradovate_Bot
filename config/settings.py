from __future__ import annotations

import os
from pathlib import Path
from typing import Any, Literal

import yaml
from pydantic import BaseModel, Field
from pydantic_settings import BaseSettings, SettingsConfigDict


class BotConfig(BaseModel):
    environment: Literal["demo", "live"] = "demo"
    log_level: str = "INFO"
    log_file: str = "logs/bot.log"


class RiskConfig(BaseModel):
    max_position_size: int = 1
    max_daily_loss: float = 500.0
    max_open_orders: int = 3


class StrategyConfig(BaseModel):
    name: str = "SMAcrossover"
    symbol: str = "NQ"
    params: dict[str, Any] = Field(default_factory=dict)


class YamlConfig(BaseModel):
    bot: BotConfig = Field(default_factory=BotConfig)
    risk: RiskConfig = Field(default_factory=RiskConfig)
    strategy: StrategyConfig = Field(default_factory=StrategyConfig)


class Settings(BaseSettings):
    model_config = SettingsConfigDict(
        env_prefix="TRADOVATE_",
        env_file=".env",
        env_file_encoding="utf-8",
        extra="ignore",
    )

    username: str = ""
    password: str = ""
    app_id: str = "AutoTrade"
    app_version: str = "1.0"
    cid: int = 0
    secret: str = ""
    env: Literal["demo", "live"] = "demo"

    # Populated from config.yaml after construction
    bot: BotConfig = Field(default_factory=BotConfig)
    risk: RiskConfig = Field(default_factory=RiskConfig)
    strategy: StrategyConfig = Field(default_factory=StrategyConfig)

    @property
    def rest_base_url(self) -> str:
        if self.env == "live":
            return "https://live.tradovateapi.com/v1"
        return "https://demo.tradovateapi.com/v1"

    @property
    def ws_trading_url(self) -> str:
        if self.env == "live":
            return "wss://live.tradovateapi.com/v1/websocket"
        return "wss://demo.tradovateapi.com/v1/websocket"

    @property
    def ws_md_url(self) -> str:
        return "wss://md.tradovateapi.com/v1/websocket"


def load_settings(config_path: str = "config.yaml") -> Settings:
    settings = Settings()

    yaml_path = Path(config_path)
    if yaml_path.exists():
        with open(yaml_path) as f:
            raw = yaml.safe_load(f) or {}
        yaml_cfg = YamlConfig.model_validate(raw)
        settings = settings.model_copy(
            update={
                "bot": yaml_cfg.bot,
                "risk": yaml_cfg.risk,
                "strategy": yaml_cfg.strategy,
                "env": yaml_cfg.bot.environment,
            }
        )

    return settings
