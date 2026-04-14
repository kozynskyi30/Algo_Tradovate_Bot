import asyncio
import logging
import sys

from config.settings import load_settings
from engine.bot_engine import BotEngine


def _configure_logging(log_level: str, log_file: str) -> None:
    import os
    os.makedirs(os.path.dirname(log_file) or ".", exist_ok=True)

    fmt = "%(asctime)s [%(levelname)s] %(name)s: %(message)s"
    level = getattr(logging, log_level.upper(), logging.INFO)

    handlers = [logging.StreamHandler(sys.stdout)]
    try:
        handlers.append(logging.FileHandler(log_file))
    except OSError:
        pass

    logging.basicConfig(level=level, format=fmt, handlers=handlers)
    # Quiet noisy third-party loggers
    logging.getLogger("websockets").setLevel(logging.WARNING)
    logging.getLogger("aiohttp").setLevel(logging.WARNING)


def main() -> None:
    settings = load_settings("config.yaml")
    _configure_logging(settings.bot.log_level, settings.bot.log_file)

    engine = BotEngine(settings)
    try:
        asyncio.run(engine.run())
    except KeyboardInterrupt:
        print("\nShutdown requested. Exiting cleanly.")
        sys.exit(0)


if __name__ == "__main__":
    main()
