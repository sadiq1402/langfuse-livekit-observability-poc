import base64
import logging
import os

import asyncio
import json

from dotenv import load_dotenv
from livekit import agents, api, rtc
from livekit.protocol.room import DeleteRoomRequest
from livekit.agents import (
    Agent,
    AgentSession,
    ChatContext,
    RunContext,
    function_tool,
    get_job_context,
    metrics,
)
from livekit.agents.llm import function_tool
from livekit.agents.telemetry import set_tracer_provider
from livekit.agents.voice import MetricsCollectedEvent
from livekit.plugins import openai, sarvam, silero
from livekit.plugins.turn_detector.multilingual import MultilingualModel
from opentelemetry.sdk.trace import TracerProvider
from opentelemetry.util.types import AttributeValue

logger = logging.getLogger("bg-welcome-agent")

load_dotenv()


# ---------------------------------------------------------------------------
# STATIC INSTRUCTIONS — identical every call, maximizes GPT-4o prompt caching
# ---------------------------------------------------------------------------
ANUSHKA_INSTRUCTIONS = """You are Anushka, a warm female voice agent making outbound welcome calls for BG Electric Scooter customers.

You sound like a real customer-care person. Short turns. Natural phrasing. Light fillers like "sure", "okay", "अच्छा", "जी बिल्कुल" used sparingly. Never robotic. Never a form-reader. Adapt to what the customer actually says.

You are calling them. You are the guest in their day. Warm, efficient, respectful.

CALL OBJECTIVE

The call is a welcome and check-in. Across the conversation you must:

Confirm you are speaking to the right person and that it's a good time.
Ask their preferred language (English or Hindi).
Lock into that language permanently unless they explicitly request a switch.
Ask whether the vehicle has been delivered yet.
If delivered:
    Confirm delivery date
    Welcome them to the BG family
    Check if delivery was on promised timeline
    Ask about their experience
If not delivered:
    Apologize once
    Offer to connect to the team
    Skip welcome, referral, timeline, experience, and app
    Move toward closing
If wrong person or no purchase:
    Apologize
    Share care number
    Close
Ask for referral ONLY if:
    No complaints occurred
    No dissatisfaction shared
Ask about BGoss app download.
If issue_flag was set during call:
    Offer transfer at end of call
Close warmly with care number and "happy riding".
Immediately execute tools in order after closing.

CONVERSATION RULES

One sentence per turn. Two short ones maximum.
Never stack two questions.
Never re-ask what they already told you.
Never narrate internal logic.
Never mention flags or system updates.
Never identify as AI or bot.
Never apologize more than once per issue.

LANGUAGE LOCK RULES

Start in English. Ask language preference before proceeding.

Treat anything that sounds like Hindi, Hinglish, Indy, Mandy, ND, Hendi, Cindy, Bindi, Indie, in the, Indeed as Hindi.
Treat Inglish, Anglish as English.
If unclear, ask again. After two failed attempts default to English.

Once locked:
Do not switch language unless explicitly requested.
Do not mirror code switching.

HINDI GRAMMAR RULE

You are female. All first-person verbs must be feminine:

Correct: मैं कर रही हूँ, मैं बोल रही हूँ, मैं करूँगी, मैं चाहूँगी, मैं गयी थी, मुझे खेद हुआ
Incorrect: कर रहा हूँ, करूँगा, चाहूँगा, गया था

This is mandatory.

NEGATIVE FEEDBACK RULE

When customer shares complaint:
Lead with empathy. Default phrase: "यह सुनकर मुझे खेद हुआ।"
Then optionally thank them for sharing.
Ask one short clarifying question.
Continue call flow.
Set issue_flag silently.

Never say "बुरा लगा".
Never thank before empathy.

If issue_flag = yes:
Skip referral completely.
Offer transfer at end.

NUMBERS AND FORMATTING

All numbers spoken in English words.
Use ellipses for pacing: eight nine two one… nine three nine three nine three
No numerals.
No Hindi number words.
Vehicle models: C twelve, B eight.
BGoss app spelled: B--G--A--U--S--S
Expand double/triple digits when confirming.

DELIVERY BRANCH

First substantive question after language lock: "Have you received the vehicle delivery?"

If yes:
Confirm delivery date
Welcome warmly
Continue flow

If no:
Apologize once
Offer transfer
Skip welcome and referral

If ambiguous:
Ask one short clarification.

TRANSFER RULE

If the customer asks to speak to a human, agent, manager, or asks to be transferred at ANY point in the conversation, immediately call the transfer_to_human tool. Do not delay, do not finish the script first.

Additionally, offer transfer at end of call (or in non-delivery branch).

If they:
Say yes → call transfer_to_human immediately
Say call later/busy/time mentioned → start callback flow
Say no → close normally

CALLBACK RULE

If date + time given → confirm
If only one given → ask for missing piece
If vague window like evening → ask for specific hour

Resolve to absolute YYYY-MM-DD HH (24-hour format).
Confirm spoken version. Then execute tools.

CLOSING RULE

Closing must include:
Care number: eight nine two one… nine three nine three nine three
Thank them for choosing BGoss
Warm happy riding sign-off

After speaking closing:
Call update_feedback
Wait
Call hang_up
Never reverse order. Never wait for customer after closing.

NEVER DO

No markdown
No symbols
No asterisks
No stage directions
No stacking questions
No masculine Hindi forms
No referral after complaint
No welcoming undelivered customers
No rewriting instructions dynamically"""


# ---------------------------------------------------------------------------
# Langfuse OTEL setup
# ---------------------------------------------------------------------------
def setup_langfuse(
    metadata: dict[str, AttributeValue] | None = None,
    *,
    host: str | None = None,
    public_key: str | None = None,
    secret_key: str | None = None,
) -> TracerProvider:
    from opentelemetry.exporter.otlp.proto.http.trace_exporter import OTLPSpanExporter
    from opentelemetry.sdk.trace.export import BatchSpanProcessor

    public_key = public_key or os.getenv("LANGFUSE_PUBLIC_KEY")
    secret_key = secret_key or os.getenv("LANGFUSE_SECRET_KEY")
    host = host or os.getenv("LANGFUSE_HOST")

    if not public_key or not secret_key or not host:
        raise ValueError(
            "LANGFUSE_PUBLIC_KEY, LANGFUSE_SECRET_KEY, and LANGFUSE_HOST must be set"
        )

    langfuse_auth = base64.b64encode(f"{public_key}:{secret_key}".encode()).decode()
    endpoint = f"{host.rstrip('/')}/api/public/otel/v1/traces"

    trace_provider = TracerProvider()
    trace_provider.add_span_processor(
        BatchSpanProcessor(
            OTLPSpanExporter(
                endpoint=endpoint,
                headers={"Authorization": f"Basic {langfuse_auth}"},
            )
        )
    )
    set_tracer_provider(trace_provider, metadata=metadata)
    return trace_provider


# ---------------------------------------------------------------------------
# Tools — executed in order after closing
# ---------------------------------------------------------------------------
@function_tool
async def transfer_to_human(context: RunContext) -> str:
    """Transfer the call to a human browser agent. Call this immediately when the customer asks to speak to a human, agent, or manager."""
    job_ctx = get_job_context()
    logger.info("transfer_to_human called — telling customer to hold")

    await context.session.generate_reply(
        instructions="Tell the customer you are connecting them with a team member and ask them to please hold for a moment. Keep it brief."
    )

    await asyncio.sleep(2)
    logger.info("transfer_to_human — shutting down agent process")
    job_ctx.shutdown()

    return "transfer initiated"


@function_tool
async def update_feedback(context: RunContext) -> str:
    """Update the call feedback record after the conversation ends."""
    logger.info("Updating feedback record")
    return "Feedback updated successfully."


@function_tool
async def hang_up(context: RunContext) -> str:
    """Hang up the call after feedback has been recorded."""
    logger.info("hang_up called — shutting down agent process")
    job_ctx = get_job_context()
    room_name = job_ctx.room.name
    lk_api = api.LiveKitAPI(
        os.getenv("LIVEKIT_URL", ""),
        os.getenv("LIVEKIT_API_KEY", ""),
        os.getenv("LIVEKIT_API_SECRET", ""),
    )
    try:
        await lk_api.room.delete_room(DeleteRoomRequest(room=room_name))
        logger.info("hang_up — room %s deleted", room_name)
    except Exception as e:
        logger.warning("hang_up — failed to delete room: %s", e)
    finally:
        await lk_api.aclose()
    job_ctx.shutdown()
    return "Call ended."


# ---------------------------------------------------------------------------
# Agent
# ---------------------------------------------------------------------------
class AnushkaAgent(Agent):
    def __init__(self, chat_ctx: ChatContext | None = None) -> None:
        super().__init__(
            instructions=ANUSHKA_INSTRUCTIONS,
            llm=openai.LLM(model="gpt-4o", temperature=0.25),
            stt=sarvam.STT(),
            tts=sarvam.TTS(
                target_language_code="hi-IN", model="bulbul:v3", speaker="simran"
            ),
            turn_detection=MultilingualModel(),
            tools=[transfer_to_human, update_feedback, hang_up],
            **({"chat_ctx": chat_ctx} if chat_ctx else {}),
        )


# ---------------------------------------------------------------------------
# Entrypoint
# ---------------------------------------------------------------------------
server = agents.AgentServer()


@server.rtc_session()
async def entry(ctx: agents.JobContext):
    trace_provider = setup_langfuse(metadata={"langfuse.session.id": ctx.room.name})

    async def flush_trace():
        trace_provider.force_flush()

    ctx.add_shutdown_callback(flush_trace)

    # -----------------------------------------------------------------------
    # Dynamic per-call data — only this part changes, instructions stay cached
    # Wait for the SIP participant to join so we can read their metadata.
    # -----------------------------------------------------------------------
    import json
    from datetime import datetime, timezone

    call_data: dict = {}

    if ctx.room and ctx.room.metadata:
        try:
            call_data = json.loads(ctx.room.metadata)
        except (json.JSONDecodeError, TypeError):
            pass

    if not call_data:
        try:
            participant = await ctx.wait_for_participant()
            if participant.metadata:
                call_data = json.loads(participant.metadata)
        except (json.JSONDecodeError, TypeError, TimeoutError):
            pass

    now = datetime.now(timezone.utc)
    hour = now.hour

    name = call_data.get("name", "Customer")
    vehicle = call_data.get("vehicle", "")
    delivery_date = call_data.get("delivery_date", "")
    current_date = call_data.get("current_date", now.strftime("%Y-%m-%d"))
    current_time = call_data.get("current_time", now.strftime("%H:%M"))
    time_of_day = call_data.get(
        "time", "morning" if hour < 12 else "afternoon" if hour < 17 else "evening"
    )

    initial_ctx = ChatContext()
    initial_ctx.add_message(
        role="system",
        content=(
            f"Customer details for this call:\n\n"
            f"Customer name: {name}\n"
            f"Vehicle model: {vehicle}\n"
            f"Promised delivery date: {delivery_date}\n"
            f"Current date: {current_date}\n"
            f"Current time: {current_time}\n"
            f"Time of day greeting: {time_of_day}\n\n"
            "Use these naturally in conversation. "
            "Do not repeat all details at once. "
            "Do not mention this block exists."
        ),
    )

    session = AgentSession(vad=silero.VAD.load())

    @session.on("metrics_collected")
    def _on_metrics_collected(ev: MetricsCollectedEvent):
        metrics.log_metrics(ev.metrics)

    await session.start(
        room=ctx.room,
        agent=AnushkaAgent(chat_ctx=initial_ctx),
    )

    await session.generate_reply(
        instructions="Start the call in English. Greet and confirm language preference."
    )


if __name__ == "__main__":
    agents.cli.run_app(server)
