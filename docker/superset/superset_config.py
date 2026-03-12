import os

# Superset specific config
ROW_LIMIT = 5000
SUPERSET_WEBSERVER_PORT = 8088

# Flask App Builder configuration
# Your App secret key
SECRET_KEY = os.environ.get('SUPERSET_SECRET_KEY', 'your_secret_key_here_change_in_production')

# The SQLAlchemy connection string to your database backend
# This connection defines the path to the database that stores your
# superset metadata (slices, connections, tables, dashboards, ...).
SQLALCHEMY_DATABASE_URI = \
    f"postgresql://{os.environ.get('DATABASE_USER', 'superset')}:" \
    f"{os.environ.get('DATABASE_PASSWORD', 'superset')}@" \
    f"{os.environ.get('DATABASE_HOST', 'superset-db')}:" \
    f"{os.environ.get('DATABASE_PORT', '5432')}/" \
    f"{os.environ.get('DATABASE_DB', 'superset')}"

# Flask-WTF flag for CSRF
WTF_CSRF_ENABLED = True
# Add endpoints that need to be exempt from CSRF protection
WTF_CSRF_EXEMPT_LIST = []
# A CSRF token that expires in 1 year
WTF_CSRF_TIME_LIMIT = 60 * 60 * 24 * 365

# Set this API key to enable Mapbox visualizations
MAPBOX_API_KEY = os.environ.get('MAPBOX_API_KEY', '')

# Cache configuration
CACHE_CONFIG = {
    'CACHE_TYPE': 'RedisCache',
    'CACHE_DEFAULT_TIMEOUT': 300,
    'CACHE_KEY_PREFIX': 'superset_',
    'CACHE_REDIS_HOST': os.environ.get('REDIS_HOST', 'superset-redis'),
    'CACHE_REDIS_PORT': os.environ.get('REDIS_PORT', 6379),
    'CACHE_REDIS_DB': 1,
}

DATA_CACHE_CONFIG = {
    'CACHE_TYPE': 'RedisCache',
    'CACHE_DEFAULT_TIMEOUT': 300,
    'CACHE_KEY_PREFIX': 'superset_data_',
    'CACHE_REDIS_HOST': os.environ.get('REDIS_HOST', 'superset-redis'),
    'CACHE_REDIS_PORT': os.environ.get('REDIS_PORT', 6379),
    'CACHE_REDIS_DB': 2,
}

# Enable feature flags
FEATURE_FLAGS = {
    "ALERT_REPORTS": True,
    "DASHBOARD_NATIVE_FILTERS": True,
    "DASHBOARD_CROSS_FILTERS": True,
    "DASHBOARD_NATIVE_FILTERS_SET": True,
    "ENABLE_TEMPLATE_PROCESSING": True,
}

# Allowed file extensions for file uploads
ALLOWED_EXTENSIONS = {"csv", "tsv", "txt", "json", "parquet"}

# Maximum file size for upload
MAX_CONTENT_LENGTH = 100 * 1024 * 1024  # 100 MB

# Configure authentication type
AUTH_TYPE = 1  # Database authentication

# Allow embedding dashboards in iframes
HTTP_HEADERS = {'X-Frame-Options': 'ALLOWALL'}

# Enable CORS if needed
ENABLE_CORS = True
CORS_OPTIONS = {
    'supports_credentials': True,
    'allow_headers': ['*'],
    'resources': ['*'],
    'origins': ['*']
}
