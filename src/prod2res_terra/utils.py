from shared import config
from shared.aws_ops import log_print


def set_google_credentials():
    """Google credentials for the Terra API and GCS, rebuilt from the secret.

    See shared.config.use_google_credentials: the credentials JSON comes from
    the secret named by GOOGLE_CREDENTIALS_SECRET (or GOOGLE_CREDENTIALS_FILE
    locally) and is never stored in S3.
    """
    try:
        path = config.use_google_credentials()
    except Exception as e:
        log_print(f"ERROR: Failed to set Google credentials: {e}")
        raise
    if path:
        log_print("Google Cloud credentials configured from the credentials secret.")
    else:
        log_print("No Google credentials secret configured; using application default credentials.")
    return path
