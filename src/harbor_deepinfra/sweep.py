"""List the sandboxes this provider created that still exist; --delete removes them."""

import argparse

import httpx

from harbor_deepinfra.environment import CREATED_BY_TAG, api_key


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--api-base", default="https://api.deepinfra.com")
    parser.add_argument("--delete", action="store_true")
    args = parser.parse_args()
    headers = {"Authorization": f"Bearer {api_key()}"}
    with httpx.Client(base_url=args.api_base, headers=headers, timeout=60) as http:
        sandboxes = http.get("/v1/sandboxes").raise_for_status().json()
        left = [
            s
            for s in sandboxes
            if s["state"] != "deleted" and CREATED_BY_TAG.items() <= s["tags"].items()
        ]
        for sandbox in left:
            session = sandbox["tags"].get("harbor_session", "")
            print(sandbox["sandbox_id"], sandbox["state"], sandbox["plan"], session)
            if args.delete:
                http.delete(f"/v1/sandboxes/{sandbox['sandbox_id']}").raise_for_status()
    print(f"{len(left)} sandbox(es) {'deleted' if args.delete else 'left'}")
    return 0 if args.delete or not left else 1


if __name__ == "__main__":
    raise SystemExit(main())
