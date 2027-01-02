package org.llm4s.agent.a2a

import org.llm4s.error.NetworkError
import org.llm4s.http.{ HttpBody, HttpRequest, HttpResponse, Llm4sHttpClient, StreamingHttpResponse }
import org.llm4s.types.Result
import org.scalatest.Assertions.fail

import java.io.ByteArrayInputStream
import java.nio.charset.StandardCharsets.UTF_8
import java.util.concurrent.{ ConcurrentLinkedDeque, CopyOnWriteArrayList }
import scala.jdk.CollectionConverters._

/** A remote agent that replies as a test says, and the replies it can give. */
private[a2a] object A2aScripted:

  val Url = "https://agents.example.com"

  /** An agent that replies to each JSON-RPC request as `react` says, and keeps the requests. */
  class Reacting(react: ujson.Value => Result[StreamingHttpResponse]) extends Llm4sHttpClient:
    val requests = new CopyOnWriteArrayList[ujson.Value]()
    def send(request: HttpRequest): Result[StreamingHttpResponse] =
      if request.url.endsWith(A2aAgentCard.WellKnownPath) then Right(json(card(request.url)))
      else
        val body = request.body match
          case HttpBody.Text(text) => ujson.read(text)
          case other               => fail(s"expected a text body, got $other")
        requests.add(body)
        react(body)
    def methods: Seq[String] = requests.asScala.toSeq.map(_("method").str)

    /** The messages sent, in order. */
    def messages: Seq[ujson.Value] = requests.asScala.toSeq.flatMap(_("params").obj.get("message"))
    def client(options: A2aClientOptions = A2aClientOptions.default, url: String = Url): A2aClient =
      A2aClient.connect(url, this, options).fold(e => fail(e.message), identity)

  /** An agent that replies with `script`, one entry for each JSON-RPC request; the last one is repeated. */
  final class Remote(script: (() => Result[StreamingHttpResponse])*)
      extends Reacting({
        val left = new ConcurrentLinkedDeque(script.asJava)
        _ => (if left.size > 1 then left.poll() else left.peek()) ()
      })

  def card(url: String): ujson.Value = ujson.Obj(
    "name"        -> "Helper",
    "description" -> "Helps",
    "supportedInterfaces" -> ujson.Arr(
      ujson.Obj(
        "url"             -> url.replace(A2aAgentCard.WellKnownPath, "/a2a"),
        "protocolBinding" -> "JSONRPC",
        "protocolVersion" -> "1.0"
      )
    ),
    "capabilities" -> ujson.Obj("streaming" -> true)
  )

  def json(value: ujson.Value): StreamingHttpResponse =
    HttpResponse(200, ujson.write(value), Map("content-type" -> Seq("application/json"))).toStreaming
  def result(value: ujson.Value): ujson.Obj = ujson.Obj("jsonrpc" -> "2.0", "id" -> 1, "result" -> value)

  def text(value: String): ujson.Obj      = ujson.Obj("text" -> value)
  def data(value: ujson.Value): ujson.Obj = ujson.Obj("data" -> value, "mediaType" -> "application/json")

  /** The task `t1` in `state`, whose status message has the id `says` and `parts`. */
  def task(state: String, says: String, parts: ujson.Value*): ujson.Obj = taskOf("t1", state, says, parts*)
  def taskOf(id: String, state: String, says: String, parts: ujson.Value*): ujson.Obj =
    val message = ujson.Obj("role" -> "ROLE_AGENT", "parts" -> parts)
    if says.nonEmpty then message("messageId") = says
    ujson.Obj(
      "id"        -> id,
      "contextId" -> "c1",
      "status"    -> ujson.Obj("state" -> s"TASK_STATE_$state", "message" -> message)
    )

  // the replies: a task as `GetTask` gives it, a stream of its changes, a JSON-RPC error, a lost connection
  def now(task: ujson.Obj)(): Result[StreamingHttpResponse] = Right(json(result(task)))
  def stream(tasks: ujson.Obj*)(): Result[StreamingHttpResponse] =
    val body = tasks.map(t => A2aSse.frame(ujson.write(result(ujson.Obj("task" -> t))))).mkString.getBytes(UTF_8)
    Right(StreamingHttpResponse(200, new ByteArrayInputStream(body), Map("content-type" -> Seq("text/event-stream"))))
  def refusal(code: Int)(): Result[StreamingHttpResponse] =
    Right(json(ujson.Obj("jsonrpc" -> "2.0", "id" -> 1, "error" -> ujson.Obj("code" -> code, "message" -> "no"))))
  def reset(): Result[StreamingHttpResponse] = Left(NetworkError("connection reset", None, Url))
