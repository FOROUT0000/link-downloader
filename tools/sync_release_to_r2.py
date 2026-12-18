"""Mirror the three public Link Downloader release packages into R2."""

import hashlib
import json
import os
import re
import subprocess
import tempfile
import time
import urllib.request
from pathlib import Path
from urllib.parse import quote


REPOSITORY = "MoyerZhang-Claude/link-downloader"
MAX_BUCKET_BYTES = 9_000_000_000
SUFFIXES = {
    "android.apk": "application/vnd.android.package-archive",
    "windows-setup.exe": "application/octet-stream",
    "windows.zip": "application/zip",
}


def get_release(tag):
    endpoint = "latest" if tag == "latest" else "tags/" + quote(tag, safe="")
    return json.loads(subprocess.check_output(
        ["gh", "api", f"repos/{REPOSITORY}/releases/{endpoint}"], text=True
    ))


def select_assets(release):
    tag = release["tag_name"]
    if not re.fullmatch(r"v\d+\.\d+\.\d+(?:[.+-][A-Za-z0-9.-]+)?", tag):
        raise ValueError(f"Unexpected release tag: {tag!r}")
    if release.get("draft") or release.get("prerelease"):
        raise ValueError("Only published stable releases can be mirrored")
    expected = {f"LinkDownloader-{tag[1:]}-{suffix}" for suffix in SUFFIXES}
    selected = [a for a in release["assets"] if a["name"] in expected]
    if {a["name"] for a in selected} != expected or len(selected) != 3:
        raise ValueError("The release must contain the Android, Windows setup and Windows ZIP packages")
    for asset in selected:
        if not re.fullmatch(r"sha256:[0-9a-f]{64}", asset.get("digest") or ""):
            raise ValueError(f"Missing GitHub SHA-256 digest: {asset['name']}")
        if not 0 < asset["size"] <= 2_000_000_000:
            raise ValueError(f"Unexpected asset size: {asset['name']}")
        if not asset["browser_download_url"].startswith(
            f"https://github.com/{REPOSITORY}/releases/download/"
        ):
            raise ValueError("Unexpected asset download origin")
    return selected


def download_verified(asset, directory):
    path = directory / asset["name"]
    digest = hashlib.sha256()
    count = 0
    request = urllib.request.Request(asset["browser_download_url"], headers={"User-Agent": "LinkDownloader-R2-Mirror"})
    with urllib.request.urlopen(request, timeout=120) as response, path.open("wb") as target:
        while block := response.read(1024 * 1024):
            count += len(block)
            if count > asset["size"]:
                raise ValueError(f"Download exceeds declared size: {asset['name']}")
            digest.update(block)
            target.write(block)
    if count != asset["size"] or "sha256:" + digest.hexdigest() != asset["digest"]:
        raise ValueError(f"Download verification failed: {asset['name']}")
    return path


def check_storage_budget(existing, assets):
    replacements = {a["name"] for a in assets}
    total = sum(size for key, size in existing.items() if key not in replacements)
    total += sum(a["size"] for a in assets)
    if total > MAX_BUCKET_BYTES:
        raise ValueError("This upload would exceed the 9 GB bucket safety limit. Review old releases before retrying.")
    return total


def publish_assets(s3, bucket, assets, paths, existing):
    pending = []
    for asset in assets:
        name = asset["name"]
        if name not in existing:
            pending.append(asset)
            continue
        current = s3.head_object(Bucket=bucket, Key=name)
        metadata = current.get("Metadata")
        stored_digest = metadata.get("sha256") if isinstance(metadata, dict) else None
        expected_digest = asset["digest"].removeprefix("sha256:")
        if stored_digest is None:
            raise ValueError(f"Refusing to overwrite an existing file without a SHA-256 digest: {name}")
        if stored_digest != expected_digest:
            raise ValueError(f"Refusing to overwrite an existing file with a different SHA-256 digest: {name}")
        if current.get("ContentLength") != asset["size"] or existing[name] != asset["size"]:
            raise ValueError(f"Refusing to overwrite an existing file with a different size: {name}")
        print(f"Already synchronized: {name}")
    for asset in pending:
        name = asset["name"]
        digest = asset["digest"].removeprefix("sha256:")
        content_type = next(value for suffix, value in SUFFIXES.items() if name.endswith("-" + suffix))
        s3.upload_file(str(paths[name]), bucket, name, ExtraArgs={
            "ContentType": content_type,
            "ContentDisposition": f'attachment; filename="{name}"',
            "CacheControl": "public, max-age=604800, immutable",
            "Metadata": {"sha256": digest},
        })
        uploaded = s3.head_object(Bucket=bucket, Key=name)
        if uploaded["ContentLength"] != asset["size"] or uploaded.get("Metadata", {}).get("sha256") != digest:
            raise ValueError(f"R2 upload verification failed: {name}")
        print(f"Published: https://dl.moyerzhang.com/{name}")


def main():
    import boto3
    from botocore.config import Config

    tag = os.environ.get("RELEASE_TAG", "latest")
    for attempt in range(12):
        release = get_release(tag)
        try:
            assets = select_assets(release)
            break
        except ValueError:
            if attempt == 11:
                raise
            time.sleep(10)

    s3 = boto3.client(
        "s3", endpoint_url=os.environ["R2_ENDPOINT"], region_name="auto",
        config=Config(signature_version="s3v4", retries={"max_attempts": 5, "mode": "standard"},
                      request_checksum_calculation="when_required", response_checksum_validation="when_required"),
    )
    bucket = os.environ["R2_BUCKET"]
    existing = {}
    for page in s3.get_paginator("list_objects_v2").paginate(Bucket=bucket):
        for obj in page.get("Contents", []):
            existing[obj["Key"]] = obj["Size"]
    total = check_storage_budget(existing, assets)
    print(f"Projected bucket storage: {total / 1e9:.3f} GB / 9 GB safety limit")

    with tempfile.TemporaryDirectory() as temporary:
        directory = Path(temporary)
        # Verify the entire release before publishing any of its files.
        paths = {a["name"]: download_verified(a, directory) for a in assets}
        publish_assets(s3, bucket, assets, paths, existing)


if __name__ == "__main__":
    main()
