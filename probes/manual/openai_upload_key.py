"""Check what an upload answers when its idempotency key is used again after a delete.

Uploads one synthetic line, sends the same upload again under the same key, deletes the
file, sends it once more under that key, and then under a new one. Each answered file is
read back by id, and every file it made is deleted. It makes no model call. Run:
DAIMON_TEST_OPENAI_API_KEY=... uv run python probes/manual/openai_upload_key.py

Last run on 2027-01-01 against a test project, three times: the key is not used. Every
upload made a file of its own, and none was answered with an earlier or a deleted one.
"""

import sys
import uuid
from pathlib import Path

import httpx

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from answer import cannot_ask, clean_up, compare, key

CONTENT = b"PROBE=1\n"


def checked(response: httpx.Response) -> httpx.Response:
    if response.status_code in {407, 408, 429} or response.status_code >= 500:
        cannot_ask(f"HTTP {response.status_code}")
    return response


def look(client: httpx.Client, made: list[str]) -> dict[str, object]:
    def upload(idempotency_key: str) -> tuple[int, str | None]:
        response = client.post(
            "/files",
            headers={"Idempotency-Key": idempotency_key},
            data={"purpose": "user_data"},
            files={"file": ("probe.txt", CONTENT, "text/plain")},
        )
        found = str(response.json()["id"]) if response.status_code == 200 else None
        if found is not None and f"/files/{found}" not in made:
            made.append(f"/files/{found}")
        return checked(response).status_code, found

    def read(file_id: str | None) -> int | None:
        if file_id is None:
            return None
        return checked(client.get(f"/files/{file_id}")).status_code

    used, fresh = str(uuid.uuid4()), str(uuid.uuid4())
    first_status, first = upload(used)
    if first is None:
        cannot_ask(f"upload HTTP {first_status}")
    again_status, again = upload(used)
    deleted = checked(client.delete(f"/files/{first}")).status_code
    gone = read(first)
    late_status, late = upload(used)
    new_status, new = upload(fresh)
    return {
        "same key while the file is there: status": again_status,
        "same key while the file is there: same file": again == first,
        "delete": deleted,
        "read after the delete": gone,
        "same key after the delete: status": late_status,
        "same key after the delete: answers the deleted file": late == first,
        "same key after the delete: that file can be read": read(late),
        "new key after the delete: status": new_status,
        "new key after the delete: another file": new not in {None, first},
        "new key after the delete: that file can be read": read(new),
    }


if __name__ == "__main__":
    with httpx.Client(
        base_url="https://api.openai.com/v1",
        headers={
            "Authorization": f"Bearer {key('DAIMON_TEST_OPENAI_API_KEY')}",
            "OpenAI-Beta": "agents=v1",
        },
        timeout=20,
    ) as client:
        made: list[str] = []
        try:
            seen = look(client, made)
        finally:
            clean_up(made, cancel=str, delete=lambda path: client.delete(path).status_code)
    compare(__file__, seen)
