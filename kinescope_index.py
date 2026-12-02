"""Build the numeric range index from videos visible to a Kinescope workspace token."""

import argparse
import json
import os
import re
import tempfile
import time
from pathlib import Path
from urllib.parse import urlencode

from agent import Kinescope, SourceError, delay_for


def listing_pages(source, **filters):
    page = 1
    total = None
    received = 0
    while True:
        query = urlencode(dict(page=page, per_page=25, **filters))
        for attempt in range(3):
            try:
                reply = source.api_json("?" + query, 15)
                break
            except SourceError as exc:
                if exc.status not in ("rate_limited", "retry_wait") or attempt == 2:
                    raise
                wait = delay_for(attempt, exc.retry_after)
                if wait > 5:
                    raise  # Never retry earlier than Retry-After to meet the local time budget.
                time.sleep(wait)
        records = reply["data"]
        pagination = reply["meta"]["pagination"]
        per_page, current_total = pagination["per_page"], pagination["total"]
        if (not isinstance(records, list) or type(pagination["page"]) is not int or pagination["page"] != page
                or type(per_page) is not int or per_page <= 0 or len(records) > per_page
                or type(current_total) is not int or current_total < 0):
            raise ValueError("Unexpected pagination in Kinescope response")
        if total is None:
            total = current_total
        received += len(records)
        if current_total != total or received > total or (received < total and len(records) < per_page):
            raise ValueError("Kinescope catalog changed or is incomplete; refresh the project")
        yield from records
        if received == total:
            return
        page += 1


class ProjectList(Kinescope):
    api = "https://api.kinescope.io/v1/projects"


def workspace_projects(token):
    result = []
    for entry in listing_pages(ProjectList({}, token)):
        if not isinstance(entry, dict) or not isinstance(entry.get("id"), str) or not re.fullmatch(
                r"[A-Za-z0-9-]{1,80}", entry["id"]):
            raise ValueError("Invalid project ID in Kinescope response")
        result.append({"id": entry["id"], "name": entry.get("name") or entry.get("title") or entry["id"]})
    return result


def project_videos(source, project_id):
    """Iterate one full authenticated project listing or raise on incomplete pagination."""
    if not isinstance(project_id, str) or not re.fullmatch(r"[A-Za-z0-9-]{1,80}", project_id):
        raise ValueError("Invalid Kinescope project ID")
    for video in listing_pages(source, project_id=project_id, order="created_at.asc"):
        if not isinstance(video, dict) or video.get("project_id") != project_id:
            raise ValueError("Video outside requested project")
        if not isinstance(video.get("id"), str) or not re.fullmatch(r"[A-Za-z0-9-]{1,80}", video["id"]):
            raise ValueError("Invalid video ID in Kinescope catalog")
        yield video


def fetch_catalog(source, project_id):
    """Return public identifiers and titles. Signed asset URLs and credentials never enter a lease."""
    result = []
    seen = set()
    for video in project_videos(source, project_id):
        vid = video["id"]
        if vid in seen:
            raise ValueError("Duplicate video across catalog pages; refresh the project")
        seen.add(vid)
        link = video.get("play_link") or ""
        if link and (not isinstance(link, str) or not Kinescope.player_link.fullmatch(link)):
            raise ValueError("Invalid player link in Kinescope catalog")
        title = video.get("title") or ""
        if not isinstance(title, str):
            raise ValueError("Invalid video title")
        result.append(dict(video_id=vid, project_id=project_id, play_link=link, title=title[:1024]))
    return result


def build_index(source, project_id):
    """Legacy CLI mapping of numeric player links to provider video IDs."""
    index = {}
    skipped = 0
    for video in project_videos(source, project_id):
        match = re.fullmatch(r"https://kinescope\.io/(0|[1-9][0-9]{0,18})/?", video.get("play_link") or "")
        if match:
            number = match.group(1)
            if number in index and index[number] != video["id"]:
                raise ValueError("Two videos have the same numeric link")
            index[number] = video["id"]
        else:
            skipped += 1
    return index, skipped


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--project", required=True)
    parser.add_argument("--output", type=Path, required=True)
    args = parser.parse_args()
    try:
        index, skipped = build_index(Kinescope({}, os.getenv("LAB_KINESCOPE_TOKEN")), args.project)
    except (ValueError, SourceError, KeyError) as exc:
        parser.exit(1, f"Workspace index unavailable: {exc}\n")
    args.output.parent.mkdir(parents=True, exist_ok=True)
    with tempfile.NamedTemporaryFile("w", dir=args.output.parent, encoding="utf-8", delete=False) as temp:
        json.dump(index, temp, indent=2)
    os.replace(temp.name, args.output)
    print(f"Numeric player links: {len(index)}; videos without numeric links: {skipped}")
