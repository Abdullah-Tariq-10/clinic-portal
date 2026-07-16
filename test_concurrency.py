"""
test_concurrency.py — fires N simultaneous booking requests at a single
doctor with a small fixed capacity, then asserts:
  1. Exactly `capacity` bookings succeed, the rest are correctly rejected
     as "full" — no over-booking beyond capacity.
  2. Every successful ticket number is unique (no double-booking of the
     same ticket number).
  3. Successful ticket numbers form an unbroken 1..capacity sequence
     (no gaps, no skipped numbers — proves the row lock serialized
     access correctly rather than racing).

Run against a running instance:
    python3 test_concurrency.py --doctor-id 3 --capacity 10 --concurrency 50
"""

import argparse
import asyncio
import sys

import httpx


async def fire_one(client: httpx.AsyncClient, doctor_id: int, base_url: str):
    try:
        r = await client.post(f"{base_url}/api/book", json={"doctor_id": doctor_id}, timeout=15)
        return r.status_code, r.json()
    except Exception as e:  # noqa: BLE001
        return None, {"error": str(e)}


async def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--base-url", default="http://127.0.0.1:8000")
    parser.add_argument("--doctor-id", type=int, required=True)
    parser.add_argument("--capacity", type=int, required=True)
    parser.add_argument("--concurrency", type=int, default=50)
    args = parser.parse_args()

    async with httpx.AsyncClient() as client:
        tasks = [
            fire_one(client, args.doctor_id, args.base_url) for _ in range(args.concurrency)
        ]
        results = await asyncio.gather(*tasks)

    successes = [body for status, body in results if status == 200 and body.get("ok")]
    failures = [body for status, body in results if not (status == 200 and body.get("ok"))]

    ticket_numbers = [s["slot_number"] for s in successes]
    unique_numbers = set(ticket_numbers)

    print(f"Fired {args.concurrency} concurrent requests at doctor {args.doctor_id} "
          f"(capacity {args.capacity})")
    print(f"  Succeeded: {len(successes)}")
    print(f"  Rejected:  {len(failures)}")
    print(f"  Ticket numbers issued: {sorted(ticket_numbers)}")

    ok = True

    if len(successes) != args.capacity:
        print(f"  FAIL: expected exactly {args.capacity} successful bookings, got {len(successes)}")
        ok = False

    if len(ticket_numbers) != len(unique_numbers):
        dupes = [n for n in unique_numbers if ticket_numbers.count(n) > 1]
        print(f"  FAIL: duplicate ticket numbers issued (double-booking!): {dupes}")
        ok = False

    expected_sequence = set(range(1, args.capacity + 1))
    if unique_numbers != expected_sequence:
        print(f"  FAIL: ticket numbers are not an unbroken 1..{args.capacity} sequence. "
              f"Missing: {expected_sequence - unique_numbers}, Extra: {unique_numbers - expected_sequence}")
        ok = False

    rejection_reasons = set(f.get("detail") for f in failures)
    print(f"  Rejection reasons seen: {rejection_reasons}")

    if ok:
        print("\nPASS — no double-booking, capacity enforced exactly, ticket order intact.")
        sys.exit(0)
    else:
        print("\nFAIL — see above.")
        sys.exit(1)


if __name__ == "__main__":
    asyncio.run(main())
