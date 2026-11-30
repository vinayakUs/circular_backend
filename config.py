import os
from pathlib import Path 
from dotenv import load_dotenv
# load_dotenv(override=True)
load_dotenv(Path(__file__).parent / ".env", override=True)

def _parse_scraper_sources(raw_value: str | None) -> tuple[str, ...]:
    if raw_value is None:
        return ()

    sources = [item.strip().upper() for item in raw_value.split(",") if item.strip()]
    return tuple(dict.fromkeys(sources))


class Config:
    # Flask session secret. No default - fail-at-use-site if missing.
    # Previously defaulted to "dev-secret-key", which meant any misconfigured
    # deploy silently ran with a publicly-known session signing key.
    SECRET_KEY = os.getenv("SECRET_KEY")
    FLASK_ENV = os.getenv("FLASK_ENV", "development")
    LOG_LEVEL = os.getenv("LOG_LEVEL", "INFO").upper()

    NVIDIA_API_KEY = os.getenv("NVIDIA_API_KEY", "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")
    MINMAX_API_KEY = os.getenv("MINMAX_API_KEY", "")
    MINMAX_BASE_URL = os.getenv("MINMAX_BASE_URL", "https://api.minimax.chat/v1")
    ACTION_ITEM_MODEL = os.getenv(
        "ACTION_ITEM_MODEL", "minimaxai/minimax-m2.7"
    )
    # ==== LDAP Configuration ====
    # For NTLM (Windows AD / Production) - set USE_NTLM=True in ldap_auth.py
    LDAP_SERVER = os.getenv("LDAP_SERVER", "ldap://localhost:389")  # e.g. ldaps://rootdc01.nseroot.com
    LDAP_PORT = int(os.getenv("LDAP_PORT", "389"))  # 636 for LDAPS (NTLM), 389 for simple bind
    LDAP_DOMAIN = os.getenv("LDAP_DOMAIN", "")  # e.g. ENSEROOT (only for NTLM)

    # For Simple Bind (OpenLDAP / Development) - set USE_NTLM=False in ldap_auth.py
    LDAP_BASE_DN = os.getenv("LDAP_BASE_DN", "dc=company,dc=com")  # only for simple bind
    LDAP_USER_DN_TEMPLATE = os.getenv("LDAP_USER_DN_TEMPLATE", "uid={username},ou=users,dc=company,dc=com")  # only for simple bind
    # ==== End LDAP ====
    # RS256 (asymmetric) - server signs with the PRIVATE key, verifies with the PUBLIC key.
    # Neither value has a committed fallback. If the env vars are missing, the auth code
    # raises RuntimeError at use-site (login route catches and returns 503).
    JWT_PRIVATE_KEY = os.getenv("JWT_PRIVATE_KEY")  # PEM-encoded RSA private key
    JWT_PUBLIC_KEY = os.getenv("JWT_PUBLIC_KEY")      # PEM-encoded RSA public key
    JWT_ALGORITHM = "RS256"
    # Access-token lifetime. MUST equal the access_token cookie's max_age -
    # cookie.py derives the cookie from this, so the two cannot drift.
    JWT_EXPIRATION_MINUTES = int(os.getenv("JWT_EXPIRATION_MINUTES", "15"))

    # ==== SESSION / COOKIES ====
    # Refresh tokens are opaque 32-byte secrets; only their SHA-256 hash is
    # persisted. Lifetime is sliding - every rotation pushes expires_at
    # forward, so an active tab never logs out. Reuse detection (revoking the
    # whole token family on replay) is the compensating control for the
    # absence of an absolute cap. 10080 minutes == 7 days.
    REFRESH_TOKEN_TTL_MINUTES = int(os.getenv("REFRESH_TOKEN_TTL_MINUTES", "10080"))
    # Grace window after a token is consumed during which re-presenting it is
    # treated as a benign concurrent rotation rather than theft. Two browser
    # tabs refreshing at once is normal usage; without this, tab 2's retry
    # would trip reuse detection and revoke the user's own session.
    REFRESH_REUSE_GRACE_SECONDS = int(os.getenv("REFRESH_REUSE_GRACE_SECONDS", "30"))

    # Auth cookie attributes. Secure defaults to true and must stay true in
    # every real deployment; set COOKIE_SECURE=false only for plain-HTTP
    # testing on a non-localhost host.
    COOKIE_SECURE = os.getenv("COOKIE_SECURE", "true").lower() == "true"
    COOKIE_SAMESITE = os.getenv("COOKIE_SAMESITE", "Strict")
    # Empty means host-only, which is right: the API and app share a host
    # behind the reverse proxy.
    COOKIE_DOMAIN = os.getenv("COOKIE_DOMAIN", "")

    # Credentialed CORS cannot use "*" - the spec forbids
    # Access-Control-Allow-Origin: * alongside Allow-Credentials: true.
    # Only fires for the Angular dev server; proxy.conf.json already
    # proxies /api in dev.
    CORS_ORIGINS = [
        r.strip()
        for r in os.getenv("CORS_ORIGINS", "http://localhost:4200").split(",")
        if r.strip()
    ]

    # ==== CAPTCHA ====
    # Self-hosted text CAPTCHA on /api/auth/login. See
    # app/auth/captcha/captcha_service.py for the consuming code.
    CAPTCHA_TTL_SECONDS = int(os.getenv("CAPTCHA_TTL_SECONDS", "300"))   # 5 min
    CAPTCHA_LENGTH = int(os.getenv("CAPTCHA_LENGTH", "5"))              # chars per answer
    CAPTCHA_IMAGE_WIDTH = int(os.getenv("CAPTCHA_IMAGE_WIDTH", "150"))
    CAPTCHA_IMAGE_HEIGHT = int(os.getenv("CAPTCHA_IMAGE_HEIGHT", "50"))
    CAPTCHA_FONT_FILE = os.getenv(
        "CAPTCHA_FONT_FILE",
        "/usr/share/fonts/truetype/liberation/LiberationSans-Regular.ttf",
    )
    DATABASE_URL = os.getenv(
        "DATABASE_URL", "oracle+oracledb://circular_user:MyAppPass123@localhost:1521/XEPDB1"
    )
    POSTGRES_URL = os.getenv(
        "POSTGRES_URL", "postgresql://postgres:postgres@localhost:5432/circular_backend"
    )
    DB_MIN_SIZE = int(os.getenv("DB_MIN_SIZE", "3"))
    DB_MAX_SIZE = int(os.getenv("DB_MAX_SIZE", "20"))
    SEBI_DETAIL_TIMEOUT_SECONDS = int(
        os.getenv("SEBI_DETAIL_TIMEOUT_SECONDS", "30")
    )
    SEBI_DETAIL_MAX_RETRIES = int(os.getenv("SEBI_DETAIL_MAX_RETRIES", "3"))
    SEBI_DETAIL_RETRY_BACKOFF_SECONDS = float(
        os.getenv("SEBI_DETAIL_RETRY_BACKOFF_SECONDS", "2")
    )
    SUMMARIZER_COLLAPSE_MAX_RETRIES = int(
        os.getenv("SUMMARIZER_COLLAPSE_MAX_RETRIES", "3")
    )
    SUMMARIZER_MAX_OUTPUT_TOKENS = int(
        os.getenv("SUMMARIZER_MAX_OUTPUT_TOKENS", "1200")
    )
    SCRAPER_DEFAULT_LOOKBACK_DAYS = int(
        os.getenv("SCRAPER_DEFAULT_LOOKBACK_DAYS", "4") # default to 1 day if no data in db fetching historical data
    ) 
    SCRAPER_ENABLED_SOURCES = _parse_scraper_sources(
        os.getenv("SCRAPER_ENABLED_SOURCES")
    )
    ENFORCEMENT_CRAWLER_BASE_URL = os.getenv(
        "ENFORCEMENT_CRAWLER_BASE_URL", "http://localhost:8001"
    ).rstrip("/")
    ENFORCEMENT_CRAWLER_AUTH_TOKEN = os.getenv(
        "ENFORCEMENT_CRAWLER_AUTH_TOKEN", ""
    )
    ELASTICSEARCH_URL = os.getenv(
        "ELASTICSEARCH_URL", "http://localhost:9200"
    )
    FRONTEND_BASE_URL = os.getenv(
        "FRONTEND_BASE_URL", "http://localhost:4200"
    )
    # FRONTEND_BASE_URL = os.getenv(
    #     "FRONTEND_BASE_URL", "https://circular-hub.go.akamai-access.com"
    # )
    ELASTICSEARCH_USERNAME = os.getenv("ELASTICSEARCH_USERNAME", "elastic")
    ELASTICSEARCH_PASSWORD = os.getenv(
        "ELASTICSEARCH_PASSWORD", "H9QWD2laWoDp3yVLWnz3MNcJ"
    )
    ELASTICSEARCH_INDEX_NAME = os.getenv(
        "ELASTICSEARCH_INDEX_NAME", "circulars_chunks"
    )
    ES_INDEXER_BATCH_SIZE = int(os.getenv("ES_INDEXER_BATCH_SIZE", "50"))
    ES_CHUNK_SIZE = int(os.getenv("ES_CHUNK_SIZE", "800"))
    ES_CHUNK_OVERLAP = int(os.getenv("ES_CHUNK_OVERLAP", "50"))
    ES_REQUEST_TIMEOUT_SECONDS = int(os.getenv("ES_REQUEST_TIMEOUT_SECONDS", "30"))
    ES_ENABLE_VECTORS = os.getenv("ES_ENABLE_VECTORS", "true").lower() == "true"
    ES_EMBEDDING_PROVIDER = os.getenv(
        "ES_EMBEDDING_PROVIDER", "sentence-transformers"
    ).strip().lower()
    ES_EMBEDDING_MODEL_NAME = os.getenv(
        "ES_EMBEDDING_MODEL_NAME", "BAAI/bge-base-en-v1.5"
    ).strip()
    ES_QUERY_EMBEDDING_INSTRUCTION = os.getenv(
        "ES_QUERY_EMBEDDING_INSTRUCTION",
        "Represent this sentence for searching relevant passages: ",
    )
    # Master-circular splitter's own embedding model. Used inside
    # semantic_sub_chunking for adjacent-sentence cosine similarity
    # (topic-shift detection), NOT for ES chunk or query embeddings.
    # Defaults to a small, fast model. Set to the same value as
    # ES_EMBEDDING_MODEL_NAME if you want to share one model load.
    ES_MASTER_SPLITTER_PROVIDER = os.getenv(
        "ES_MASTER_SPLITTER_PROVIDER", "sentence-transformers"
    ).strip().lower()
    ES_MASTER_SPLITTER_MODEL = os.getenv(
        "ES_MASTER_SPLITTER_MODEL", "BAAI/bge-base-en-v1.5"
    ).strip()
    ES_SEARCH_DEFAULT_STRATEGY = os.getenv(
        "ES_SEARCH_DEFAULT_STRATEGY", "hybrid"
    ).strip().lower()
    ES_ENABLE_CONTEXTUAL_RETRIEVAL = os.getenv(
        "ES_ENABLE_CONTEXTUAL_RETRIEVAL", "true"
    ).lower() == "true"
    ES_CONTEXTUAL_MODEL = os.getenv(
        "ES_CONTEXTUAL_MODEL", "minimaxai/minimax-m2.7"
    )
    ES_CONTEXTUAL_MAX_TOKENS = int(
        os.getenv("ES_CONTEXTUAL_MAX_TOKENS", "600")
    )
    SUMMARIZATION_MODEL = os.getenv("SUMMARIZATION_MODEL", "minimaxai/minimax-m2.7")
    ES_RRF_WINDOW_SIZE = int(os.getenv("ES_RRF_WINDOW_SIZE", "100"))
    ES_KNN_NUM_CANDIDATES = int(os.getenv("ES_KNN_NUM_CANDIDATES", "1000"))
    ES_RRF_RANK_CONSTANT = int(os.getenv("ES_RRF_RANK_CONSTANT", "60"))
    RAG_MODEL = os.getenv("RAG_MODEL", "minimaxai/minimax-m2.7")
    RAG_MAX_CHUNKS = int(os.getenv("RAG_MAX_CHUNKS", "20"))
    RAG_MAX_TOKENS = int(os.getenv("RAG_MAX_TOKENS", "20000"))
    LLM_PROVIDER = os.getenv("LLM_PROVIDER", "nvidia").strip().lower()

    # Natural-language search engine (app/services/search_engine)
    OPENAI_API_KEY = os.getenv("OPENAI_API_KEY", "tp-sv5cveiik521op89bpomudt8avglow8fbtipm1hvus9ich8m")
    OPENAI_BASE_URL = os.getenv("OPENAI_BASE_URL", "https://token-plan-sgp.xiaomimimo.com/v1")  # proxy/gateway for ChatAnthropic; empty = api.anthropic.com
    SEARCH_PARSER_MODEL = os.getenv("SEARCH_PARSER_MODEL", "mimo-v2.6-pro")
    SEARCH_AGENT_MODEL = os.getenv("SEARCH_AGENT_MODEL", "mimo-v2.6-pro")
    SEARCH_SUMMARY_MODEL = os.getenv("SEARCH_SUMMARY_MODEL", "mimo-v2.6-pro")
    SEARCH_AGENT_MAX_STEPS = int(os.getenv("SEARCH_AGENT_MAX_STEPS", "5"))
    # Share of query words a chunk must contain to count as a text match.
    SEARCH_CHUNK_MIN_OVERLAP = float(os.getenv("SEARCH_CHUNK_MIN_OVERLAP", "0.4"))
    OLLAMA_API_KEY = os.getenv("OLLAMA_API_KEY", "")
    OLLAMA_BASE_URL = os.getenv("OLLAMA_BASE_URL", "http://localhost:11434/v1")
    AWS_S3_BUCKET = os.getenv("AWS_S3_BUCKET", "my-app-dev-bucket")
    AWS_S3_REGION = os.getenv("AWS_S3_REGION", "us-east-1")
    AWS_ACCESS_KEY_ID = os.getenv("AWS_ACCESS_KEY_ID", "test")
    AWS_SECRET_ACCESS_KEY = os.getenv("AWS_SECRET_ACCESS_KEY", "test")
    AWS_S3_ENDPOINT_URL = os.getenv("AWS_S3_ENDPOINT_URL", "http://localhost:4566")

    # SMTP / Email settings
    SMTP_HOST = os.getenv("SMTP_HOST", "smtp.company.com")
    SMTP_PORT = int(os.getenv("SMTP_PORT", "587"))
    SMTP_USERNAME = os.getenv("SMTP_USERNAME", "")
    SMTP_PASSWORD = os.getenv("SMTP_PASSWORD", "")
    SMTP_USE_TLS = os.getenv("SMTP_USE_TLS", "true").lower() == "true"
    SMTP_FROM_EMAIL = os.getenv("SMTP_FROM_EMAIL", "circulars@company.com")
    SMTP_FROM_NAME = os.getenv("SMTP_FROM_NAME", "CircularHub")

    # ==== Email backend selection ====
    # "smtp"     - direct Gmail/any SMTP server (dev/CI)
    # "splitter" - org notification splitter v3 (prod)
    EMAIL_BACKEND = os.getenv("EMAIL_BACKEND", "smtp").strip().lower()

    # ==== Internal Notification Splitter (org email/SMS gateway) ====
    # v3 endpoint returns a transactionID; v1/v2 do not.
    # Required fields per v3 docs: appName, from, to, subject, html.
    INTERNAL_SPLITTER_EMAIL_URL = os.getenv(
        "INTERNAL_SPLITTER_EMAIL_URL",
        "https://uatnotificationsplitter.nse.co.in:8060/v3/email/send",
    )
    INTERNAL_SPLITTER_AUTH_TOKEN = os.getenv(
        "INTERNAL_SPLITTER_AUTH_TOKEN",
        "bm90aWZpY2F0aW9uLXNwbGl0dGVyLXRyYW5zYWN0aW9uYWw=",
    )
    INTERNAL_SPLITTER_APP_NAME = os.getenv("INTERNAL_SPLITTER_APP_NAME", "CircularHub")
    INTERNAL_SPLITTER_TIMEOUT_SECONDS = float(
        os.getenv("INTERNAL_SPLITTER_TIMEOUT_SECONDS", "10")
    )
    SUMMARY_GRACE_PERIOD_HOURS = int(os.getenv("SUMMARY_GRACE_PERIOD_HOURS", "10"))

    # ==== MFA / OTP ====
    OTP_LENGTH = int(os.getenv("OTP_LENGTH", "6"))
    OTP_TTL_SECONDS = int(os.getenv("OTP_TTL_SECONDS", "300"))
    OTP_MAX_ATTEMPTS = int(os.getenv("OTP_MAX_ATTEMPTS", "3"))
    MFA_PENDING_TOKEN_TTL_SECONDS = int(os.getenv("MFA_PENDING_TOKEN_TTL_SECONDS", "300"))
    # Pepper for HMAC-SHA256 of OTP codes. Generate with:
    #   python -c "import secrets; print(secrets.token_hex(32))"
    # MUST be set in env; make_mfa_services() raises if missing.
    OTP_PEPPER_SECRET = os.getenv("OTP_PEPPER_SECRET", "")
