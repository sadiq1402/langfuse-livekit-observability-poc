"""
Setup script for LiveKit SIP inbound calling.

Prerequisites:
1. A SIP trunk provider (Twilio / Telnyx / Vonage) with a phone number
2. Configure the provider to send INVITE to your EC2 public IP on port 5060 (UDP)
3. EC2 security group must allow inbound UDP 5060 (SIP signaling) and UDP 10000-60000 (RTP media)

Usage:
    python setup_sip_inbound.py create-trunk
    python setup_sip_inbound.py create-dispatch-rule
    python setup_sip_inbound.py list
"""
import argparse
import os
import sys

from dotenv import load_dotenv
from livekit.api import LiveKitAPI
from livekit.protocol.sip import (
    CreateSIPInboundTrunkRequest,
    CreateSIPDispatchRuleRequest,
    ListSIPInboundTrunkRequest,
    ListSIPDispatchRuleRequest,
    SIPInboundTrunkInfo,
    SIPDispatchRule,
    SIPDispatchRuleIndividual,
)
import asyncio

load_dotenv()

LIVEKIT_URL = os.getenv("LIVEKIT_URL", "wss://livekit-server-demo.axlrev.ai")
LIVEKIT_API_KEY = os.getenv("LIVEKIT_API_KEY", "").strip()
LIVEKIT_API_SECRET = os.getenv("LIVEKIT_API_SECRET", "").strip()


async def create_inbound_trunk(allowed_numbers: list[str] | None = None):
    api = LiveKitAPI(LIVEKIT_URL, LIVEKIT_API_KEY, LIVEKIT_API_SECRET)
    trunk = SIPInboundTrunkInfo(
        name="inbound-trunk",
        numbers=["+918035316755"],
        allowed_numbers=allowed_numbers or [],
        allowed_addresses=["zt.plivo.com", "13.52.9.100/32"],
    )
    result = await api.sip.create_sip_inbound_trunk(
        CreateSIPInboundTrunkRequest(trunk=trunk)
    )
    print(f"Created inbound trunk: {result}")
    await api.aclose()
    return result


async def create_dispatch_rule(room_prefix: str = "sip-inbound"):
    api = LiveKitAPI(LIVEKIT_URL, LIVEKIT_API_KEY, LIVEKIT_API_SECRET)
    rule = SIPDispatchRule(
        dispatch_rule_individual=SIPDispatchRuleIndividual(
            room_prefix=room_prefix + "-",
            pin="",
        ),
    )
    result = await api.sip.create_sip_dispatch_rule(
        CreateSIPDispatchRuleRequest(rule=rule)
    )
    print(f"Created dispatch rule: {result}")
    await api.aclose()
    return result


async def list_trunks_and_rules():
    api = LiveKitAPI(LIVEKIT_URL, LIVEKIT_API_KEY, LIVEKIT_API_SECRET)

    trunks = await api.sip.list_sip_inbound_trunk(ListSIPInboundTrunkRequest())
    print("=== Inbound Trunks ===")
    for t in trunks.items:
        print(f"  ID: {t.sip_trunk_id}, Name: {t.name}, Numbers: {t.numbers}")

    rules = await api.sip.list_sip_dispatch_rule(ListSIPDispatchRuleRequest())
    print("\n=== Dispatch Rules ===")
    for r in rules.items:
        print(f"  ID: {r.sip_dispatch_rule_id}, Rule: {r.rule}")

    await api.aclose()


async def main():
    parser = argparse.ArgumentParser(description="Setup LiveKit SIP inbound calling")
    parser.add_argument(
        "action",
        choices=["create-trunk", "create-dispatch-rule", "list"],
    )
    parser.add_argument("--room-prefix", default="sip-inbound")
    parser.add_argument(
        "--allowed-numbers",
        nargs="*",
        help="Optional: restrict to specific caller numbers (E.164 format)",
    )
    args = parser.parse_args()

    if args.action == "create-trunk":
        await create_inbound_trunk(args.allowed_numbers)
    elif args.action == "create-dispatch-rule":
        await create_dispatch_rule(args.room_prefix)
    elif args.action == "list":
        await list_trunks_and_rules()


if __name__ == "__main__":
    asyncio.run(main())
