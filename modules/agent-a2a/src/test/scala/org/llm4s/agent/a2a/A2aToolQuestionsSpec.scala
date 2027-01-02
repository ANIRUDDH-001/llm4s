package org.llm4s.agent.a2a

import org.llm4s.agent.{
  Agent,
  AgentFixture,
  AgentResult,
  AgentStatus,
  CompletionFixture,
  ScriptedLLMClient,
  SpecTools
}
import org.llm4s.agent.graph.{
  GraphError,
  GraphRuntime,
  InMemoryCheckpointer,
  InterruptId,
  RunConfig,
  TenantId,
  ThreadId
}
import org.llm4s.agent.graph.middleware.{ AgentMiddleware, MiddlewareId, ToolCallRequest }
import org.llm4s.agent.graph.tool.{ ToolContext, ToolOutcome }
import org.llm4s.http.StreamingHttpResponse
import org.llm4s.llmconnect.model.{ AssistantMessage, ToolCall, ToolCallId, ToolMessage }
import org.llm4s.testutil.TestTimeLimit
import org.llm4s.types.Result
import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers
import upickle.default.read

/** A run that pauses because the remote agent behind an [[A2aTool]] waits for an answer or a sign-in. */
class A2aToolQuestionsSpec extends AnyFlatSpec with TestTimeLimit with Matchers:

  import A2aScripted.*
  import AgentFixture.{ error, value }

  private val both   = A2aPause.values.toSet
  private val thread = ThreadId("t")

  private val which = task("INPUT_REQUIRED", "m1", text("Which order?"), data(ujson.Obj("orders" -> ujson.Arr(17, 18))))
  private val when  = task("INPUT_REQUIRED", "m2", text("Which day?"))
  private val done  = task("COMPLETED", "m4", text("It is on its way."))
  private val signIn   = task("AUTH_REQUIRED", "a1", text("Sign in at https://login.example.com/x"))
  private val canceled = task("CANCELED", "m6")

  private def approval(interrupt: ujson.Value): ujson.Obj =
    task("INPUT_REQUIRED", "m7", text("Approve refund of 900?"), data(ujson.Obj("interrupts" -> ujson.Arr(interrupt))))

  /** An agent whose model sends each of `messages` to the remote agent in one turn, then ends its turn. */
  final private class Caller(
    client: A2aClient,
    pauseOn: Set[A2aPause],
    messages: Seq[String] = Seq("where is my order?"),
    store: InMemoryCheckpointer = new InMemoryCheckpointer,
    middleware: Seq[AgentMiddleware] = Nil,
    resumedOnly: Boolean = false
  ):
    private val calls =
      messages.zipWithIndex.map((m, i) => ToolCall(ToolCallId(s"c$i"), "helper", ujson.Obj("message" -> m)))
    private val asks = Option.when(!resumedOnly)(CompletionFixture.withMessage(AssistantMessage(None, calls)))
    val model        = ScriptedLLMClient.of(asks.toSeq :+ CompletionFixture.simple("done")*)
    val agent: Agent = AgentFixture.built(
      Agent
        .builder("caller", model)
        .withToolSet(SpecTools.set(A2aTool(client, "helper", "Knows the orders", pauseOn = pauseOn)))
        .withMiddleware(middleware*)
        .withRuntime(new GraphRuntime(store))
    )

    def run(): AgentResult                                        = agent.run(thread, "go").value
    def resume(answers: (InterruptId, ujson.Value)*): AgentResult = agent.resume(thread, answers.toMap).value

    /** The tool's results, as the model reads them. */
    def results: Seq[String] = model.sent.last.collect { case m: ToolMessage => m.content }

  private def pending(result: AgentResult): Seq[(InterruptId, A2aRequest)] = result.status match
    case AgentStatus.Suspended(s) => s.questions.map((id, q) => id -> read[A2aRequest](q.question))
    case other                    => fail(s"expected a pause, got $other")

  "A question" should "pause the run, and its answer go to the same remote task" in {
    val remote  = new Remote(stream(which), now(which), stream(done))
    val caller  = new Caller(remote.client(), both)
    val (id, q) = pending(caller.run()).head
    q should matchPattern { case A2aQuestion(_, "t1", Some("c1"), Some("m1"), "Which order?", _) => }
    remote.methods shouldBe Seq("SendStreamingMessage")

    caller.resume(id -> "17").answer shouldBe Some("done")
    caller.results shouldBe Seq("It is on its way.")
    remote.methods shouldBe Seq("SendStreamingMessage", "GetTask", "SendStreamingMessage")
    val sent = remote.messages.last
    (sent("taskId").str, sent("parts")) shouldBe (("t1", ujson.Arr(text("17"))))
  }

  it should "take an answer that is JSON as data, and may be followed by another question" in {
    val remote = new Remote(stream(which), now(which), stream(when), now(when), stream(done))
    val caller = new Caller(remote.client(), both)
    val second = caller.resume(pending(caller.run()).head._1 -> ujson.Obj("order" -> 17))
    pending(second).map(_._2) should matchPattern { case Seq(A2aQuestion(_, "t1", _, Some("m2"), "Which day?", _)) => }

    caller.resume(pending(second).head._1 -> "Monday").answer shouldBe Some("done")
    remote.messages.tail.map(_("parts")) shouldBe
      Seq(ujson.Arr(data(ujson.Obj("order" -> 17))), ujson.Arr(text("Monday")))
    remote.messages.map(_("messageId").str).distinct should have size 3
  }

  it should "stay open when the answer is blank" in {
    val remote = new Remote(stream(which))
    val caller = new Caller(remote.client(), both)
    val first  = pending(caller.run())
    pending(caller.resume(first.head._1 -> " ")).map(_._2) shouldBe first.map(_._2)
    remote.methods shouldBe Seq("SendStreamingMessage")
  }

  it should "be answered after a restart, by the same agent built again" in {
    val remote = new Remote(stream(which), now(which), stream(done))
    val store  = new InMemoryCheckpointer
    val id     = pending(new Caller(remote.client(), both, store = store).run()).head._1

    val restarted = new Caller(remote.client(), both, store = store, resumedOnly = true)
    restarted.resume(id -> "17").answer shouldBe Some("done")
    restarted.results shouldBe Seq("It is on its way.")
    remote.messages.last("taskId").str shouldBe "t1"
  }

  it should "not be answered through a client of another agent" in {
    val store = new InMemoryCheckpointer
    val id    = pending(new Caller(new Remote(stream(which)).client(), both, store = store).run()).head._1

    val other  = new Remote(stream(done))
    val caller = new Caller(other.client(url = "https://other.example.com"), both, store = store, resumedOnly = true)
    caller.resume(id -> "17")
    caller.results.head should include("not the one this tool calls now")
    other.methods shouldBe empty
  }

  it should "not be answered by another tenant" in {
    val remote = new Remote(stream(which))
    val caller = new Caller(remote.client(), both)
    val mine   = RunConfig().withTenantId(TenantId("mine"))
    val id     = pending(caller.agent.run(thread, "go", mine).value).head._1
    val theirs = RunConfig().withTenantId(TenantId("theirs"))
    caller.agent.resume(thread, Map(id -> "17"), theirs).error shouldBe a[GraphError.TenantMismatch]
    remote.methods shouldBe Seq("SendStreamingMessage")
  }

  "An answer given twice" should "have the same message id both times" in {
    object Twice extends AgentMiddleware:
      val id: MiddlewareId = MiddlewareId("twice")
      override def wrapToolCall(request: ToolCallRequest, context: ToolContext)(next: () => ToolOutcome): ToolOutcome =
        next()
        next()
    val remote = new Reacting(request =>
      if request("method").str == "GetTask" then now(which)()
      else if request("params")("message").obj.contains("taskId") then stream(done)()
      else stream(which)()
    )
    val caller = new Caller(remote.client(), both, middleware = Seq(Twice))
    caller.resume(pending(caller.run()).head._1 -> "17").answer shouldBe Some("done")
    val answers = remote.messages.filter(_.obj.contains("taskId")).map(_("messageId").str)
    answers should have size 2
    answers.distinct should have size 1
  }

  "Two calls that pause at once" should "each get their own answer" in {
    def asks(id: String)   = taskOf(id, "INPUT_REQUIRED", s"q-$id", text(s"How many $id?"))
    def finish(id: String) = taskOf(id, "COMPLETED", s"d-$id", text(s"$id packed"))
    val remote = new Reacting(request =>
      val params = request("params")
      if request("method").str == "GetTask" then now(asks(params("id").str))()
      else
        params("message").obj.get("taskId") match
          case Some(id) => stream(finish(id.str))()
          case None     => stream(asks(params("message")("parts")(0)("text").str))()
    )
    val caller  = new Caller(remote.client(), both, messages = Seq("apples", "pears"))
    val waiting = pending(caller.run())
    waiting.map(_._2.taskId) should contain theSameElementsAs Seq("apples", "pears")
    caller.resume(waiting.map((id, q) => id -> ujson.Str(s"${q.taskId} x3"))*).answer shouldBe Some("done")
    caller.results should contain theSameElementsAs Seq("apples packed", "pears packed")
    remote.messages.collect {
      case m if m.obj.contains("taskId") => m("taskId").str -> m("parts")(0)("text").str
    } should
      contain theSameElementsAs Seq("apples" -> "apples x3", "pears" -> "pears x3")
  }

  "A sign-in" should "pause the run, and nothing of what resumes it be sent" in {
    for given_ <- Seq[ujson.Value](ujson.True, "token-123") do
      val remote  = new Remote(stream(signIn), now(done))
      val caller  = new Caller(remote.client(), both)
      val (id, q) = pending(caller.run()).head
      q should matchPattern { case A2aSignIn(_, "t1", _, _, "Sign in at https://login.example.com/x") => }
      caller.resume(id -> given_).answer shouldBe Some("done")
      caller.results shouldBe Seq("It is on its way.")
      remote.methods shouldBe Seq("SendStreamingMessage", "GetTask")
      (remote.requests.toString should not).include("token-123")
  }

  it should "end the remote task when nobody signs in" in {
    val remote = new Remote(stream(signIn), now(canceled))
    val caller = new Caller(remote.client(), both)
    caller.resume(pending(caller.run()).head._1 -> ujson.False).answer shouldBe Some("done")
    caller.results.head should include("Nobody signed in")
    remote.methods shouldBe Seq("SendStreamingMessage", "CancelTask")
  }

  /** What the model reads when the run does not pause, after the remote task was cancelled. */
  private def refused(asks: ujson.Obj, pauseOn: Set[A2aPause]): String =
    val remote = new Remote(stream(asks), now(canceled))
    val caller = new Caller(remote.client(), pauseOn)
    caller.run().answer shouldBe Some("done")
    remote.methods shouldBe Seq("SendStreamingMessage", "CancelTask")
    caller.results.head

  "A pause that the application did not allow" should "not happen" in {
    for pauseOn <- Seq(Set.empty[A2aPause], Set(A2aPause.SignIn)) do
      refused(which, pauseOn) should include("Which order?")
    for pauseOn <- Seq(Set.empty[A2aPause], Set(A2aPause.Question)) do
      val read = refused(signIn, pauseOn)
      read should include("needs somebody to sign in")
      (read should not).include("login.example.com")
  }

  it should "not show the model what somebody has to approve" in {
    val own       = ujson.Obj("id" -> "i1", "kind" -> "approval")
    val delegated = ujson.Obj("id" -> "i1", "kind" -> "delegated", "request" -> ujson.Obj("kind" -> "approval"))
    for interrupt <- Seq(own, delegated) do
      val read = refused(approval(interrupt), Set.empty)
      read should include("needs somebody's approval")
      (read should not).include("900")
    refused(approval(ujson.Obj("id" -> "i1", "kind" -> "question")), Set.empty) should include("900")
    pending(new Caller(new Remote(stream(approval(own))).client(), both).run()) should have size 1
  }

  "A question too large to keep" should "end the remote task instead of pausing" in {
    def asks(size: Int) = task("INPUT_REQUIRED", "m1", text("x" * size))
    refused(asks(A2aTool.MaxRequestBytes), both) should include("more than can be kept")
    // counted in bytes, not in characters
    refused(task("INPUT_REQUIRED", "m1", text("\u20ac" * (A2aTool.MaxRequestBytes / 2))), both) should include(
      "more than can"
    )
    pending(
      new Caller(new Remote(stream(asks(A2aTool.MaxRequestBytes - 1000))).client(), both).run()
    ) should have size 1
  }

  "A failure after the answer" should "leave no remote task waiting" in {
    def after(replies: (() => Result[StreamingHttpResponse])*) =
      val remote = new Remote((() => stream(which)()) +: replies*)
      val caller = new Caller(remote.client(), both)
      caller.resume(pending(caller.run()).head._1 -> "17").answer shouldBe Some("done")
      (caller.results.head, remote.methods.drop(1))

    after(now(which), refusal(-32602), now(canceled))._2 shouldBe Seq("GetTask", "SendStreamingMessage", "CancelTask")
    // ended or gone: there is nothing to cancel
    val (failure, methods) = after(now(which), stream(task("FAILED", "m5", text("no such order"))))
    failure should include("no such order")
    methods shouldBe Seq("GetTask", "SendStreamingMessage")
    after(refusal(-32001))._2 shouldBe Seq("GetTask")
  }

  "A tool that may not pause" should "declare no question" in {
    val client = new Remote(stream(done)).client()
    A2aTool(client, "helper", "Helps") should not be a[org.llm4s.agent.graph.tool.AgentTool.Asking[?, ?, ?]]
    A2aTool(client, "helper", "Helps", pauseOn = both) shouldBe a[org.llm4s.agent.graph.tool.AgentTool.Asking[?, ?, ?]]
  }
