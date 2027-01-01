// A scripted A2A agent on the official A2A JavaScript SDK, for llm4s's own client (A2aServersCheck). 127.0.0.1 only.
// Usage: node server.mjs <port> [whole]   ("whole": the card offers no streaming)
// What a message says decides what the agent does.
import { randomUUID } from 'node:crypto';
import express from 'express';
import { DefaultRequestHandler, InMemoryTaskStore, AgentEvent } from '@a2a-js/sdk/server';
import { agentCardHandler, jsonRpcHandler, UserBuilder } from '@a2a-js/sdk/server/express';
import { Role, TaskState } from '@a2a-js/sdk';

const port = Number(process.argv[2]);
const streaming = process.argv[3] !== 'whole';
const part = (value) => ({ content: { $case: 'text', value }, metadata: undefined, filename: '', mediaType: 'text/plain' });
const sleep = (ms) => new Promise((done) => setTimeout(done, ms));
const cancelled = new Set();

const executor = {
  async execute(ctx, bus) {
    const { taskId, contextId, userMessage } = ctx;
    const text = userMessage.parts.map((p) => (p.content?.$case === 'text' ? p.content.value : '')).join('');
    const say = (value, task = taskId) => ({
      messageId: randomUUID(), contextId, taskId: task, role: Role.ROLE_AGENT, parts: [part(value)],
      metadata: undefined, extensions: [], referenceTaskIds: [],
    });
    const status = (state, message) => bus.publish(AgentEvent.statusUpdate({
      taskId, contextId, metadata: undefined, status: { state, message, timestamp: new Date().toISOString() },
    }));
    const artifact = (value, append, lastChunk) => bus.publish(AgentEvent.artifactUpdate({
      taskId, contextId, append, lastChunk, metadata: undefined,
      artifact: { artifactId: 'a', name: 'answer', description: '', parts: [part(value)], metadata: undefined, extensions: [] },
    }));
    if (text === 'message') {
      bus.publish(AgentEvent.message(say('just a message', '')));
      return bus.finished();
    }
    if (!ctx.task) bus.publish(AgentEvent.task({
      id: taskId, contextId, artifacts: [], history: [userMessage], metadata: undefined,
      status: { state: TaskState.TASK_STATE_SUBMITTED, message: undefined, timestamp: new Date().toISOString() },
    }));
    status(TaskState.TASK_STATE_WORKING);
    if (text === 'ask') status(TaskState.TASK_STATE_INPUT_REQUIRED, say('Which colour?'));
    else if (text === 'fail') status(TaskState.TASK_STATE_FAILED, say('no such order'));
    else if (text === 'slow') {
      for (let i = 0; i < 300 && !cancelled.has(taskId); i++) await sleep(100);
      status(cancelled.has(taskId) ? TaskState.TASK_STATE_CANCELED : TaskState.TASK_STATE_COMPLETED);
    } else {
      if (text === 'pieces') ['one ', 'two ', 'three'].forEach((t, i) => artifact(t, i > 0, i === 2));
      else artifact('OK', false, true);
      status(TaskState.TASK_STATE_COMPLETED);
    }
    bus.finished();
  },
  async cancelTask(taskId) { cancelled.add(taskId); },
};

const card = {
  name: 'JavaScript SDK', description: 'Scripted', version: '1', provider: undefined,
  supportedInterfaces: [{ url: `http://127.0.0.1:${port}/rpc`, protocolBinding: 'JSONRPC', tenant: '', protocolVersion: '1.0' }],
  capabilities: { streaming, pushNotifications: false, extensions: [] }, securitySchemes: {}, securityRequirements: [],
  defaultInputModes: ['text/plain'], defaultOutputModes: ['text/plain'], signatures: [],
  skills: [{ id: 's', name: 's', description: 's', tags: ['s'], examples: [], inputModes: [], outputModes: [], securityRequirements: [] }],
};
const requestHandler = new DefaultRequestHandler(card, new InMemoryTaskStore(), executor);
const app = express();
app.use('/.well-known/agent-card.json', agentCardHandler({ agentCardProvider: requestHandler }));
app.use('/rpc', jsonRpcHandler({ requestHandler, userBuilder: UserBuilder.noAuthentication }));
app.listen(port, '127.0.0.1', () => console.log(`ready on ${port}`));
