"""Google Drive helper for static game assets and backups.

Configure GOOGLE_SERVICE_ACCOUNT_JSON (full service-account JSON string) and
GOOGLE_DRIVE_FOLDER_ID in Render environment variables. Share the Drive folder
with the service-account email. Never commit credentials.
"""
import io
import json
import os
from google.oauth2.service_account import Credentials
from googleapiclient.discovery import build
from googleapiclient.http import MediaIoBaseDownload, MediaIoBaseUpload

SCOPES = ["https://www.googleapis.com/auth/drive"]

def _drive():
    raw = os.environ.get("GOOGLE_SERVICE_ACCOUNT_JSON")
    if not raw:
        raise RuntimeError("Google Drive is not configured")
    credentials = Credentials.from_service_account_info(json.loads(raw), scopes=SCOPES)
    return build("drive", "v3", credentials=credentials, cache_discovery=False)

def upload_asset(filename: str, data: bytes, mime_type: str = "application/octet-stream") -> str:
    folder_id = os.environ.get("GOOGLE_DRIVE_FOLDER_ID")
    if not folder_id:
        raise RuntimeError("GOOGLE_DRIVE_FOLDER_ID is not configured")
    media = MediaIoBaseUpload(io.BytesIO(data), mimetype=mime_type, resumable=True)
    result = _drive().files().create(
        body={"name": filename, "parents": [folder_id]},
        media_body=media, fields="id"
    ).execute()
    return result["id"]

def download_asset(file_id: str) -> bytes:
    request = _drive().files().get_media(fileId=file_id)
    stream = io.BytesIO()
    downloader = MediaIoBaseDownload(stream, request)
    done = False
    while not done:
        _, done = downloader.next_chunk()
    return stream.getvalue()
