"""An A2A 1.0 agent on the official Python SDK that asks: 127.0.0.1 only; usage: sdk_server.py <port> stream|whole"""
import asyncio, sys, uvicorn
from starlette.applications import Starlette
from a2a.helpers.proto_helpers import new_task_from_user_message
from a2a.server.agent_execution.agent_executor import AgentExecutor
from a2a.server.request_handlers import DefaultRequestHandler
from a2a.server.routes import create_agent_card_routes, create_jsonrpc_routes
from a2a.server.tasks.inmemory_task_store import InMemoryTaskStore
from a2a.server.tasks.task_updater import TaskUpdater
from a2a.types import AgentCapabilities, AgentCard, AgentInterface, AgentSkill, Part

class Exec(AgentExecutor):
    answers = {}
    async def execute(self, ctx, q):
        part = ctx.message.parts[0]
        text = part.text or str(part.data)
        u = TaskUpdater(q, ctx.task_id, ctx.context_id)
        say = lambda t: u.new_agent_message([Part(text=t)])
        if ctx.current_task is None:
            await q.enqueue_event(new_task_from_user_message(ctx.message))
            await u.start_work()
            if text == "login":
                await u.requires_auth(say("sign in at https://login.example.com"))
                await asyncio.sleep(2)  # the person signs in elsewhere
                await u.start_work()
                await u.add_artifact(parts=[Part(text="signed in, done")]); await u.complete(); return
            await u.requires_input(say("which order?")); return
        got = self.answers.setdefault(ctx.task_id, [])
        got.append(text); print("ANSWER", ctx.message.message_id, text, flush=True)
        await u.start_work()
        if len(got) == 1:
            await u.requires_input(say("which day?")); return
        await u.add_artifact(parts=[Part(text=" + ".join(got))]); await u.complete()
    async def cancel(self, ctx, q):
        await TaskUpdater(q, ctx.task_id, ctx.context_id).cancel()

port, streaming = int(sys.argv[1]), sys.argv[2] == "stream"
card = AgentCard(name="Python SDK", description="d", version="1", default_input_modes=["text"], default_output_modes=["text"],
    supported_interfaces=[AgentInterface(url=f"http://127.0.0.1:{port}/rpc", protocol_binding="JSONRPC", protocol_version="1.0")],
    capabilities=AgentCapabilities(streaming=streaming), skills=[AgentSkill(id="s", name="s", description="s", tags=["s"])])
h = DefaultRequestHandler(agent_executor=Exec(), task_store=InMemoryTaskStore(), agent_card=card)
uvicorn.run(Starlette(routes=[*create_jsonrpc_routes(request_handler=h, rpc_url="/rpc"), *create_agent_card_routes(agent_card=card)]), host="127.0.0.1", port=port, log_level="warning")
