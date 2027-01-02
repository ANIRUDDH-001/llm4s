package org.llm4s.agent.a2a

import org.llm4s.agent.{ Agent, AgentFixture, AgentStatus, CompletionFixture, ScriptedLLMClient, SpecTools }
import org.llm4s.agent.graph.{ GraphRuntime, InMemoryCheckpointer, InterruptId, ThreadId }
import org.llm4s.http.Llm4sHttpClient
import org.llm4s.llmconnect.model.ToolMessage
import org.scalatest.funsuite.AnyFunSuite
import org.scalatest.matchers.should.Matchers
import upickle.default.read

/** Not committed: A2aTool against an agent on the official Python SDK (sdk_server.py), ports 9973 (streams) and 9974. */
class LiveToolSpec extends AnyFunSuite with Matchers:
  import AgentFixture.value
  private val thread = ThreadId("t")
  private def agent(port: Int, store: InMemoryCheckpointer, says: Option[String], pauseOn: Set[A2aPause] = A2aPause.values.toSet) =
    val client = A2aClient.connect(s"http://127.0.0.1:$port", Llm4sHttpClient.create()).fold(e => fail(e.formatted), identity)
    val calls  = says.toSeq.map(m => CompletionFixture.withToolCall("helper", ujson.Obj("message" -> m)))
    val model  = ScriptedLLMClient.of(calls :+ CompletionFixture.simple("done")*)
    val tools  = SpecTools.set(A2aTool(client, "helper", "Helps", pauseOn = pauseOn))
    (AgentFixture.built(Agent.builder("caller", model).withToolSet(tools).withRuntime(new GraphRuntime(store))), model)
  private def pending(r: org.llm4s.agent.AgentResult): (InterruptId, A2aRequest) = r.status match
    case AgentStatus.Suspended(s) => s.questions.head._1 -> read[A2aRequest](s.questions.head._2.question)
    case other                    => fail(other.toString)
  private def result(m: ScriptedLLMClient) = m.sent.last.collect { case t: ToolMessage => t.content }.last

  for (port, how) <- Seq(9973 -> "stream", 9974 -> "whole") do
    test(s"$how: two questions, each answered by an agent built again") {
      val store    = new InMemoryCheckpointer
      val (id1, q1) = pending(agent(port, store, Some("go"))._1.run(thread, "go").value)
      q1 should matchPattern { case A2aQuestion(_, _, _, _, "which order?", _) => }
      val (id2, q2) = pending(agent(port, store, None)._1.resume(thread, Map(id1 -> "17")).value)
      q2 should matchPattern { case A2aQuestion(_, _, _, _, "which day?", _) => }
      q2.taskId shouldBe q1.taskId
      val (last, model) = agent(port, store, None)
      last.resume(thread, Map(id2 -> ujson.Obj("day" -> "Monday"))).value.answer shouldBe Some("done")
      info(result(model)); result(model) should (startWith("17 + ").and(include("Monday")))
    }
    test(s"$how: a sign-in") {
      val (a, model) = agent(port, new InMemoryCheckpointer, Some("login"))
      val (id, s)    = pending(a.run(thread, "go").value)
      s should matchPattern { case A2aSignIn(_, _, _, _, "sign in at https://login.example.com") => }
      a.resume(thread, Map(id -> ujson.True)).value
      result(model) shouldBe "signed in, done"
    }
    test(s"$how: no pause without leave") {
      val (a, model) = agent(port, new InMemoryCheckpointer, Some("go"), Set.empty)
      a.run(thread, "go").value.answer shouldBe Some("done")
      result(model) should include("which order?")
    }
