from pydantic_settings import BaseSettings, SettingsConfigDict


class Settings(BaseSettings):
    model_config = SettingsConfigDict(
        env_file=".env", env_file_encoding="utf-8", extra="ignore"
    )

    PROJECT_NAME: str = "Kafka Stream Engine"
    API_V1_STR: str = "/api/v1"

    # Engine Settings
    MAX_QUEUE_SIZE: int = 1000
    PROCESSING_DELAY_SEC: float = 0.05

    # Observability
    LOG_LEVEL: str = "INFO"

    # Kafka configuration (sourcing and streaming)
    KAFKA_BOOTSTRAP_SERVERS: str = "localhost:9092"
    KAFKA_APP_TOPIC: str = "orders-enriched"
    KAFKA_STREAM_TOPIC: str = "orders-stream"
    KAFKA_ERROR_TOPIC: str = "orders-stream-errors"
    KAFKA_HYDRATION_TOPIC: str = "orders-hydration"
    KAFKA_APP: str = "order-processor-group"

    PRODUCER_NAME: str = "ORDER_PROCESSOR_SERVICE"
    MESSAGE_VERSION: str = "3"  # Split by '/' e.g., '1/2/3'

    # Database Settings
    DB_DRIVER: str = "sqlite+aiosqlite"  # Default to local sqlite for showcase
    DB_HOST: str = "localhost"
    DB_PORT: int = 5432
    DB_NAME: str = "orders_db"
    DB_USER: str = "postgres"
    DB_PASSWORD: str = "postgres"
    DB_ROLE: str = "writer"

    # FSM
    FSM_STRICT_MODE: bool = False


settings = Settings()
