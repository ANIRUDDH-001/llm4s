"""A scripted Google ADK agent served over A2A, for llm4s's own client (A2aServersCheck). 127.0.0.1 only.

Usage: python server.py <port>. What a message says decides what the agent does.
"""
import asyncio
import sys

import uvicorn
from google.adk.a2a.utils.agent_to_a2a import to_a2a
from google.adk.agents.base_agent import BaseAgent
from google.adk.events.event import Event
from google.genai import types


class Scripted(BaseAgent):
    async def _run_async_impl(self, ctx):
        text = "".join(p.text or "" for p in ctx.user_content.parts)

        def event(part, **more):
            return Event(
                invocation_id=ctx.invocation_id,
                author=self.name,
                content=types.Content(role="model", parts=[part]),
                **more,
            )

        if text == "ask":
            call = types.FunctionCall(id="q1", name="ask_user", args={"question": "Which colour?"})
            yield event(types.Part(function_call=call), long_running_tool_ids={"q1"})
        elif text == "fail":
            raise RuntimeError("secret detail")
        elif text == "slow":
            await asyncio.sleep(30)
            yield event(types.Part(text="slept"))
        elif text == "pieces":
            for piece in ("one ", "two ", "three"):
                yield event(types.Part(text=piece), partial=True)
            yield event(types.Part(text="one two three"))
        else:
            yield event(types.Part(text="OK"))


port = int(sys.argv[1])
app = to_a2a(Scripted(name="scripted", description="Scripted"), host="127.0.0.1", port=port)
uvicorn.run(app, host="127.0.0.1", port=port, log_level="info")
