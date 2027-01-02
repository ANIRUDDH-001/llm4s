package org.llm4s.agent.a2a

import org.llm4s.agent.graph.tool.{ AgentTool, AgentToolSpec, ToolContent, ToolContext, ToolOutcome }
import org.llm4s.annotation.Experimental
import org.llm4s.error.{ CancelledError, LLMError, ValidationError }
import org.llm4s.toolapi.Schema
import org.llm4s.types.Result
import upickle.default.ReadWriter

import java.nio.charset.StandardCharsets.UTF_8
import scala.concurrent.duration.FiniteDuration

/** What may pause a run that uses an [[A2aTool]]. */
@Experimental
enum A2aPause:

  /** The remote agent asks a question ([[A2aQuestion]]), an approval included. */
  case Question

  /** The remote agent needs somebody to sign in ([[A2aSignIn]]). */
  case SignIn

/**
 * A remote A2A agent as a tool: the model writes a message, [[A2aClient]] sends it, and the remote agent's answer is the
 * call's result.
 *
 *  - '''What the model reads.''' `name` and `description` are the application's. The remote agent's card has both too, but
 *    another party wrote them, and a tool's description is read as instructions.
 *  - '''Conversation.''' Each call starts a new one, so the message has to say everything the remote agent needs.
 *  - '''Failures''' to reach the agent, or of its task, are an error the model sees, and the run goes on. One run
 *    of the tool sends the message once, since the agent may have acted on it.
 *  - '''Repeats.''' The runtime may run a call again: `recover` after a crash, a failure or a cancellation, or a retrying
 *    wrapper. The message is sent again then, with the same `messageId`, the call's `idempotencyKey`. Only an agent that
 *    checks the id notices the repeat, and A2A does not make it do so.
 *  - '''Cancel.''' When the run is cancelled, or the tool's timeout ends the call, the remote task is cancelled too if
 *    the agent has named it by then: with its first event, or only at the end when the agent does not stream.
 *  - '''Questions.''' A task that waits for an answer or a sign-in is cancelled, unless `pauseOn` allows that pause. The
 *    model sees a question's text, and can call again with the answer in its message. Of an approval or a sign-in it
 *    sees only that somebody else has to decide, so that it does not make the decision up.
 *  - '''Pauses.''' With `pauseOn` the run suspends instead, and the pending question is the [[A2aRequest]]. What
 *    resumes it goes to the same remote task:
 *      - an [[A2aQuestion]] takes its answer: a string is sent as text, any other JSON as data;
 *      - an [[A2aSignIn]] takes `true` once somebody has signed in, and `false` to give up. Nothing of it is sent.
 *
 * The application checks who may answer: the answer is sent with this client's credentials, whoever gave it. Questions
 * and answers are stored with the thread, so neither may hold a credential. A pause lasts as long as the thread's
 * `Checkpointer` does; after a restart, the same agent needs a tool of this name, over a client of the same remote agent.
 * A repeated answer is a best effort, as [[A2aClient.answer]] says.
 *
 * The answer is another party's text and reaches the model as it is, as a web page read by a tool would.
 */
@Experimental
object A2aTool:

  /** The arguments of one call. */
  final case class Args(message: String) derives ReadWriter

  /**
   * The tool over `client`. Its spec takes the usual settings through the returned tool's `spec`; `timeout` bounds one
   * call, in place of the longer [[A2aClientOptions.callTimeout]].
   *
   * @param name        the tool's name, which must match `[a-zA-Z0-9_-]{1,64}`.
   * @param description what the remote agent can do, and when to ask it.
   * @param pauseOn     what the remote agent may pause the run for; nothing by default, since a run without anybody to
   *                    answer would never end.
   */
  def apply(
    client: A2aClient,
    name: String,
    description: String,
    timeout: Option[FiniteDuration] = None,
    pauseOn: Set[A2aPause] = Set.empty
  ): AgentTool[Args] =
    val spec = AgentToolSpec[Args](
      name,
      description,
      Schema
        .`object`[Args]("The message to the agent")
        .withRequiredField(
          "message",
          Schema.string("What to ask the agent. It sees only this message, so include everything it needs.")
        )
    ).withValidation(args => Either.cond(!args.message.isBlank, (), ValidationError("message", "must not be blank")))
      .withTimeout(timeout)
    // a tool that never asks does not declare a question either
    if pauseOn.isEmpty then AgentTool(spec)((args, context) => start(client, pauseOn, args, context))
    else new Pausing(client, pauseOn, spec)

  final private class Pausing(client: A2aClient, pauseOn: Set[A2aPause], base: AgentToolSpec[Args])
      extends AgentTool.Asking[Args, A2aRequest, ujson.Value](base):

    def execute(args: Args, context: ToolContext): ToolOutcome = start(client, pauseOn, args, context)

    def resume(args: Args, request: A2aRequest, answer: ujson.Value, context: ToolContext): ToolOutcome =
      if request.agent != client.agent.url then
        failed("The remote agent that asked is not the one this tool calls now.")
      else
        (request, answer) match
          // there is nothing to send, so the question stays open
          case (_: A2aQuestion, ujson.Str(text)) if text.isBlank => ask(request)
          case (question: A2aQuestion, _) =>
            val input = answer match
              case ujson.Str(text) => A2aInput.Text(text)
              case data            => A2aInput.Data(data)
            // the same in every run of this resume, and another one for the next question
            val id = context.effectKey("a2a.answer").value
            outcome(client, pauseOn, client.answer(question, input, Some(id)), Some(question.taskId))
          case (signIn: A2aSignIn, ujson.False) =>
            client.cancel(signIn.taskId)
            failed("Nobody signed in for the remote agent, and its task was cancelled.")
          case (signIn: A2aSignIn, _) => outcome(client, pauseOn, client.signedIn(signIn), Some(signIn.taskId))

  private def start(client: A2aClient, pauseOn: Set[A2aPause], args: Args, context: ToolContext): ToolOutcome =
    outcome(client, pauseOn, client.deliver(context.idempotencyKey.asString, args.message)(_ => ()), None)

  /** What the call comes to after `reply`. `resumed` is the task the call went on with. */
  private def outcome(
    client: A2aClient,
    pauseOn: Set[A2aPause],
    reply: Result[A2aAnswer],
    resumed: Option[String]
  ): ToolOutcome =
    def pause(request: A2aRequest, kind: A2aPause, otherwise: String): ToolOutcome =
      val allowed = pauseOn.contains(kind)
      if allowed && size(request) <= MaxRequestBytes then ToolOutcome.Ask(request)
      else
        client.cancel(request.taskId)
        failed(
          if allowed then "The remote agent asked for more than can be kept, and its task was cancelled." else otherwise
        )
    reply match
      case Right(answer) if answer.state == A2aTaskState.InputRequired =>
        answer.question match
          case Some(question) => pause(question, A2aPause.Question, refusal(question, answer.text))
          case None           => failed(s"$CannotAnswer: ${answer.text}")
      case Right(answer)                         => ToolOutcome.success(ToolContent.Json(ujson.Str(shown(answer))))
      case Left(A2aError.SignInRequired(signIn)) => pause(signIn, A2aPause.SignIn, NeedsSignIn)
      case Left(error: CancelledError)           => ToolOutcome.Fatal(error)
      case Left(error) =>
        unfinished(error, resumed).foreach(client.cancel)
        failed(error.message)

  /** The most one request may hold, as JSON: every checkpoint of the thread stores it. */
  private[a2a] val MaxRequestBytes = 64 * 1024

  private def size(request: A2aRequest): Int = upickle.default.write(request).getBytes(UTF_8).length

  private val CannotAnswer = "The remote agent asked for input, which this call cannot give"
  private val NeedsSignIn =
    "The remote agent needs somebody to sign in, which this call cannot do. Its task was cancelled."

  /** What the model sees of a question it is not to answer, or of one it may answer with another call. */
  private def refusal(question: A2aQuestion, text: String): String =
    if question.asksApproval then
      "The remote agent needs somebody's approval, which this call cannot give. Its task was cancelled."
    else s"$CannotAnswer: $text"

  /** The remote task that may still be there after `error`, waiting or running with nobody to hear of it. */
  private def unfinished(error: LLMError, resumed: Option[String]): Option[String] = error match
    case A2aError.NoAnswer(taskId, _, _, _)                     => Some(taskId)
    case _: A2aError.NotCompleted | _: A2aError.TaskUnavailable => None
    case _                                                      => resumed

  /** The answer's text, and the names of the parts the client did not read, so the model does not take it for all. */
  private def shown(answer: A2aAnswer): String =
    val left = Option.when(answer.otherParts.nonEmpty)(s"[Not shown: ${answer.otherParts.mkString(", ")}]")
    val text = Option.when(!answer.text.isBlank)(answer.text)
    if text.isEmpty && left.isEmpty then "[The remote agent finished without an answer.]"
    else (text ++ left).mkString("\n")

  private def failed(problem: String): ToolOutcome = ToolOutcome.Error(problem)
