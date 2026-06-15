from pydantic_settings import BaseSettings, SettingsConfigDict

class Settings(BaseSettings):
    model_config = SettingsConfigDict(env_file=".env", env_file_encoding="utf-8")

    PROJECT_NAME: str = "Event Stream Engine"
    API_V1_STR: str = "/api/v1"
    
    # Engine Settings
    MAX_QUEUE_SIZE: int = 1000
    PROCESSING_DELAY_SEC: float = 0.05
    
    # Observability
    LOG_LEVEL: str = "INFO"

settings = Settings()
