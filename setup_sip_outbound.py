"""
Setup script for LiveKit SIP outbound calling.

Prerequisites:
1. A SIP trunk provider (Twilio / Telnyx / Vonage / Plivo) with outbound capability
2. Provider credentials (SIP address, auth username, auth password)

Usage:
    python setup_sip_outbound.py create-trunk --address sip.plivo.com --username AUTH_ID --password AUTH_TOKEN --number +918035316755
    python setup_sip_outbound.py list
    python setup_sip_outbound.py call --trunk-id ST_xxx --to +919876543210 --name "Rajesh" --vehicle "C12" --delivery-date "2026-05-28"
"""
import argparse
import asyncio
import json
import os
import uuid

from dotenv import load_dotenv
from livekit.api import LiveKitAPI
from livekit.protocol.sip import (
    CreateSIPOutboundTrunkRequest,
    CreateSIPParticipantRequest,
    ListSIPOutboundTrunkRequest,
    SIPOutboundTrunkInfo,
)

load_dotenv()

LIVEKIT_URL = os.getenv("LIVEKIT_URL", "wss://livekit-server-demo.axlrev.ai")
LIVEKIT_API_KEY = os.getenv("LIVEKIT_API_KEY", "").strip()
LIVEKIT_API_SECRET = os.getenv("LIVEKIT_API_SECRET", "").strip()


async def create_outbound_trunk(
    address: str,
    numbers: list[str],
    auth_username: str = "",
    auth_password: str = "",
    name: str = "outbound-trunk",
):
    api = LiveKitAPI(LIVEKIT_URL, LIVEKIT_API_KEY, LIVEKIT_API_SECRET)
    trunk = SIPOutboundTrunkInfo(
        name=name,
        address=address,
        numbers=numbers,
        auth_username=auth_username,
        auth_password=auth_password,
    )
    result = await api.sip.create_sip_outbound_trunk(
        CreateSIPOutboundTrunkRequest(trunk=trunk)
    )
    print(f"Created outbound trunk: {result}")
    await api.aclose()
    return result


async def list_outbound_trunks():
    api = LiveKitAPI(LIVEKIT_URL, LIVEKIT_API_KEY, LIVEKIT_API_SECRET)
    trunks = await api.sip.list_sip_outbound_trunk(ListSIPOutboundTrunkRequest())
    print("=== Outbound Trunks ===")
    for t in trunks.items:
        print(f"  ID: {t.sip_trunk_id}, Name: {t.name}, Address: {t.address}, Numbers: {t.numbers}")
    if not trunks.items:
        print("  (none)")
    await api.aclose()


async def make_outbound_call(
    trunk_id: str,
    to_number: str,
    customer_name: str = "Customer",
    vehicle: str = "",
    delivery_date: str = "",
):
    from datetime import datetime, timezone

    api = LiveKitAPI(LIVEKIT_URL, LIVEKIT_API_KEY, LIVEKIT_API_SECRET)

    now = datetime.now(timezone.utc)
    hour = now.hour
    time_of_day = "morning" if hour < 12 else "afternoon" if hour < 17 else "evening"

    room_name = f"sip-outbound-{to_number.replace('+', '')}_{uuid.uuid4().hex[:8]}"

    metadata = json.dumps({
        "name": customer_name,
        "vehicle": vehicle,
        "delivery_date": delivery_date,
        "current_date": now.strftime("%Y-%m-%d"),
        "current_time": now.strftime("%H:%M"),
        "time": time_of_day,
    })

    result = await api.sip.create_sip_participant(
        CreateSIPParticipantRequest(
            sip_trunk_id=trunk_id,
            sip_call_to=to_number,
            room_name=room_name,
            participant_identity=f"sip-caller-{to_number}",
            participant_name=customer_name,
            participant_metadata=metadata,
            play_dialtone=True,
            wait_until_answered=True,
        )
    )
    print(f"Outbound call initiated:")
    print(f"  Room: {room_name}")
    print(f"  To: {to_number}")
    print(f"  Customer: {customer_name}")
    print(f"  SIP Participant: {result}")
    await api.aclose()
    return result


async def main():
    parser = argparse.ArgumentParser(description="Setup LiveKit SIP outbound calling")
    sub = parser.add_subparsers(dest="action", required=True)

    trunk_parser = sub.add_parser("create-trunk")
    trunk_parser.add_argument("--address", required=True, help="SIP provider address (e.g. sip.plivo.com)")
    trunk_parser.add_argument("--number", required=True, nargs="+", help="Outbound caller ID numbers (E.164)")
    trunk_parser.add_argument("--username", default="", help="SIP auth username")
    trunk_parser.add_argument("--password", default="", help="SIP auth password")
    trunk_parser.add_argument("--name", default="outbound-trunk", help="Trunk display name")

    sub.add_parser("list")

    call_parser = sub.add_parser("call")
    call_parser.add_argument("--trunk-id", required=True, help="Outbound trunk ID (ST_xxx)")
    call_parser.add_argument("--to", required=True, help="Phone number to call (E.164)")
    call_parser.add_argument("--name", default="Customer", help="Customer name")
    call_parser.add_argument("--vehicle", default="", help="Vehicle model")
    call_parser.add_argument("--delivery-date", default="", help="Promised delivery date")

    args = parser.parse_args()

    if args.action == "create-trunk":
        await create_outbound_trunk(
            address=args.address,
            numbers=args.number,
            auth_username=args.username,
            auth_password=args.password,
            name=args.name,
        )
    elif args.action == "list":
        await list_outbound_trunks()
    elif args.action == "call":
        await make_outbound_call(
            trunk_id=args.trunk_id,
            to_number=args.to,
            customer_name=args.name,
            vehicle=args.vehicle,
            delivery_date=args.delivery_date,
        )


if __name__ == "__main__":
    asyncio.run(main())
