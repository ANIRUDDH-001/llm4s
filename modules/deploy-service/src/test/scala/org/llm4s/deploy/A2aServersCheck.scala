package org.llm4s.deploy

import org.llm4s.agent.a2a.*
import org.llm4s.error.CancelledError
import org.llm4s.http.Llm4sHttpClient

import java.util.concurrent.atomic.AtomicReference
import java.util.concurrent.{ CountDownLatch, Executors, TimeUnit }
import scala.concurrent.duration.Duration
import scala.concurrent.{ Await, ExecutionContext, Future }
import scala.util.Try

/**
 * [[A2aClient]] against agents that llm4s did not write: `js/server.mjs` and `adk/server.py` in
 * `modules/deploy-service/a2a-clients`. It is the other direction of [[A2aClientsServer]], in the same workflow. Exits 1
 * if any check fails. Locally, with the packages installed as described there:
 * {{{
 * node js/server.mjs 9981 & node js/server.mjs 9982 whole & /tmp/adk/bin/python adk/server.py 9983 &
 * sbt "deployService/Test/runMain org.llm4s.deploy.A2aServersCheck js=http://127.0.0.1:9981 js-whole=http://127.0.0.1:9982 adk=http://127.0.0.1:9983"
 * }}}
 */
object A2aServersCheck {

  private val http = Llm4sHttpClient.create()

  final private class Checks(name: String, client: A2aClient) {
    private val js       = name.startsWith("js")
    private val streamed = name != "js-whole"

    private def expect(condition: Boolean, got: => Any): Unit = if (!condition) sys.error(s"got $got")

    private def ask(text: String): (A2aAnswer, Seq[A2aUpdate]) = {
      val updates = Seq.newBuilder[A2aUpdate]
      (client.stream(text)(u => updates += u).fold(e => sys.error(e.formatted), identity), updates.result())
    }

    /** The task's state as the other side reports it, asked for without [[A2aClient]]. */
    private def stateOf(taskId: String): String = {
      val request =
        ujson.Obj("jsonrpc" -> "2.0", "id" -> 1, "method" -> "GetTask", "params" -> ujson.Obj("id" -> taskId))
      val headers = Map("Content-Type" -> "application/json", "A2A-Version" -> "1.0")
      val reply   = http.post(client.agent.url, headers, request.render()).fold(e => sys.error(e.formatted), _.body)
      Try(ujson.read(reply)("result")("status")("state").str).getOrElse(sys.error(reply))
    }

    private val common = Seq[(String, () => Unit)](
      "reads the card" -> (() => expect(client.agent.streaming == streamed, client.agent)),
      "gets an answer" -> { () =>
        val (answer, updates) = ask("hello")
        expect(answer.state == A2aTaskState.Completed && answer.text == "OK", answer)
        expect(updates.headOption.contains(A2aUpdate.Started(answer.taskId.orNull, answer.contextId)), updates)
      },
      "puts an answer in pieces together" -> { () =>
        val (answer, updates) = ask("pieces")
        expect(answer.state == A2aTaskState.Completed && answer.text == "one two three", answer)
        val pieces = updates.collect { case A2aUpdate.Text(_, text, append) => text -> append }
        // ADK sends the pieces as status messages, and then the whole text as the artifact
        if (name == "js") expect(pieces == Seq("one " -> false, "two " -> true, "three" -> true), pieces)
        else expect(pieces == Seq("one two three" -> false), pieces)
      },
      "sees a question" -> { () =>
        val (answer, _) = ask("ask")
        expect(answer.state == A2aTaskState.InputRequired && answer.taskId.nonEmpty, answer)
        // ADK sends the question as the data of a function call, which the client names and does not read
        if (js) expect(answer.statusMessage.contains("Which colour?"), answer)
        else expect(answer.otherParts == Vector("data"), answer)
      },
      "sees a failure" -> { () =>
        client.send("fail") match {
          case Left(A2aError.NotCompleted(A2aTaskState.Failed, _, _, reason)) =>
            expect(reason.exists(r => if (js) r == "no such order" else r.nonEmpty), reason)
          case other => sys.error(s"got $other")
        }
      },
      (if (streamed) "cancels the remote task when interrupted" else "gives up when interrupted") -> { () =>
        val task    = new AtomicReference[String]()
        val started = new CountDownLatch(1)
        val result  = new AtomicReference[Any]()
        val caller = Thread.ofPlatform().start { () =>
          result.set(client.stream("slow") {
            case A2aUpdate.Started(id, _) => task.set(id); started.countDown()
            case _                        => ()
          })
        }
        // without a stream the task is not known before it ends, so there is nothing to wait for
        val seen = started.await(if (streamed) 10 else 1, TimeUnit.SECONDS)
        caller.interrupt()
        caller.join(10000)
        expect(result.get match { case Left(_: CancelledError) => true; case _ => false }, result.get)
        expect(seen == streamed, s"a task: $seen")
        if (streamed) expect(stateOf(task.get) == "TASK_STATE_CANCELED", stateOf(task.get))
      }
    )

    private val onlyJs = Seq[(String, () => Unit)](
      "gets an answer without a task" -> { () =>
        val (answer, _) = ask("message")
        expect(answer.text == "just a message" && answer.taskId.isEmpty && answer.contextId.nonEmpty, answer)
      }
    )

    def all: Seq[(String, () => Unit)] = common ++ (if (js) onlyJs else Nil)
  }

  def main(args: Array[String]): Unit = {
    val threads = Executors.newVirtualThreadPerTaskExecutor()
    val results = args.toSeq.flatMap { arg =>
      val Array(name, url) = arg.split("=", 2): @unchecked
      A2aClient.connect(url, http) match {
        case Left(error) => Seq(Future.successful((s"$name connects", Some(error.formatted))))
        case Right(client) =>
          new Checks(name, client).all.map { case (what, check) =>
            Future((s"$name $what", Try(check()).failed.toOption.map(_.getMessage)))(using
              ExecutionContext.fromExecutor(threads)
            )
          }
      }
    }
    val failures = results.map(Await.result(_, Duration(60, TimeUnit.SECONDS))).count { case (what, failure) =>
      println(failure.fold(s"ok   $what")(f => s"FAIL $what: $f"))
      failure.nonEmpty
    }
    if (args.isEmpty || failures > 0) sys.exit(1)
  }
}
