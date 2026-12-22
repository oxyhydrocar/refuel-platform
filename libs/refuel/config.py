import os


def env(name: str, default: str | None = None) -> str:
    value = os.getenv(name, default)
    if value is None:
        raise RuntimeError(f"{name} is not set")
    return value


def env_int(name: str, default: int) -> int:
    return int(os.getenv(name, str(default)))


def env_float(name: str, default: float) -> float:
    return float(os.getenv(name, str(default)))


DATABASE_URL = env("DATABASE_URL", "postgresql://refuel:refuel@localhost:5432/refuel")
REDIS_URL = env("REDIS_URL", "redis://localhost:6379/0")
EVENTS_STREAM = "refuel.events"

PRICING_URL = env("PRICING_URL", "http://localhost:8002")
PAYMENTS_URL = env("PAYMENTS_URL", "http://localhost:8003")
PROVIDER_URL = env("PROVIDER_URL", "http://localhost:8090")
