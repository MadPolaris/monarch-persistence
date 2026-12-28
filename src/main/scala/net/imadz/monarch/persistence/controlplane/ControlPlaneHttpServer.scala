package net.imadz.monarch.persistence.controlplane

import akka.actor.typed.{ActorRef, ActorSystem}
import com.sun.net.httpserver.{HttpExchange, HttpServer}
import net.imadz.monarch.domain._

import java.io.InputStream
import java.net.InetSocketAddress
import java.nio.charset.StandardCharsets.UTF_8
import java.time.Instant
import java.util.concurrent.{ArrayBlockingQueue, Executor, ThreadFactory, ThreadPoolExecutor, TimeUnit}
import scala.concurrent.ExecutionContext
import scala.jdk.CollectionConverters._
import scala.util.{Failure, Success}

/** Running JDK 11 `HttpServer` handle for standalone `monarch-control-plane` (strictly non-blocking). */
final class ControlPlaneHttpServerHandle(
    val boundAddress: InetSocketAddress,
    private val server: HttpServer,
    private val shutdownExecutor: () => Unit
) {
  def stop(delaySeconds: Int = 0): Unit = {
    server.stop(delaySeconds)
    shutdownExecutor()
  }
}

object ControlPlaneHttpServer {

  private val CoreWorkerCount: Int = 1
  private val WorkerKeepAliveSeconds: Long = 60L
  private val HttpPayloadTooLarge: Int = 413
  private val HttpInternalError: Int = 500
  private val PayloadTooLargeJson: String = """{"error":"PAYLOAD_TOO_LARGE"}"""
  private val InternalErrorJson: String = """{"error":"INTERNAL_ERROR"}"""
  private val ControlContextPath: String = "/control"
  private val ContentTypeHeader: String = "Content-Type"
  private val WorkerThreadName: String = "monarch-control-plane-http"

  /** Starts a non-blocking JDK 11 `HttpServer` serving `ControlPlaneHttpRoutes` on `/control`. */
  def start(
      config: ControlPlaneHttpConfig,
      routes: ControlPlaneHttpRoutes
  )(implicit ec: ExecutionContext): ControlPlaneHttpServerHandle = {
    val server = HttpServer.create(new InetSocketAddress(config.host, config.port), 0)
    val daemonFactory: ThreadFactory = (r: Runnable) => {
      val t = new Thread(r, WorkerThreadName)
      t.setDaemon(true)
      t
    }
    val executor = new ThreadPoolExecutor(
      CoreWorkerCount,
      config.maxWorkers,
      WorkerKeepAliveSeconds,
      TimeUnit.SECONDS,
      new ArrayBlockingQueue[Runnable](config.maxQueueSize),
      daemonFactory,
      new ThreadPoolExecutor.AbortPolicy()
    )
    server.setExecutor(executor: Executor)
    server.createContext(
      ControlContextPath,
      (exchange: HttpExchange) => {
        val headers = exchange.getRequestHeaders.asScala.map { case (k, v) =>
          k -> v.asScala.headOption.getOrElse("")
        }.toMap
        readBoundedBody(exchange.getRequestBody, config.maxBodyBytes) match {
          case Left(_) =>
            writeExchange(exchange, ControlHttpResponse(HttpPayloadTooLarge, PayloadTooLargeJson))
          case Right(bodyBytes) =>
            val req = ControlHttpRequest(
              method = exchange.getRequestMethod,
              path = exchange.getRequestURI.getPath,
              headers = headers,
              body = new String(bodyBytes, UTF_8)
            )
            routes.handle(req).onComplete {
              case Success(resp) => writeExchange(exchange, resp)
              case Failure(_) => writeExchange(exchange, ControlHttpResponse(HttpInternalError, InternalErrorJson))
            }
        }
      }
    )
    server.start()
    new ControlPlaneHttpServerHandle(server.getAddress, server, () => executor.shutdown())
  }

  private def readBoundedBody(in: InputStream, maxBodyBytes: Int): Either[Unit, Array[Byte]] = {
    val bytes = in.readNBytes(maxBodyBytes + 1)
    if (bytes.length > maxBodyBytes) Left(()) else Right(bytes)
  }

  private def writeExchange(exchange: HttpExchange, resp: ControlHttpResponse): Unit = {
    val bytes = resp.body.getBytes(UTF_8)
    exchange.getResponseHeaders.set(ContentTypeHeader, resp.contentType)
    exchange.sendResponseHeaders(resp.status, bytes.length.toLong)
    val os = exchange.getResponseBody
    try os.write(bytes)
    finally os.close()
  }
}

/** Standalone / embedded assembly handle for `monarch-control-plane`. Private signing key stays strictly inside
  * `ControlPlaneActor`; ONLY `publicKeyVerifier` is exposed to consumers.
  */
final class ControlPlaneStandaloneHandle(
    val controlPlaneId: String,
    val controlPlane: ActorRef[ControlPlaneCommand],
    val publicKeyVerifier: TokenProofVerifier,
    val httpServer: ControlPlaneHttpServerHandle
) {
  def stop(): Unit = {
    httpServer.stop(0)
    controlPlane ! ControlPlaneCommand.StopControlPlane
  }
}

object ControlPlaneStandaloneRuntime {

  /** Validates protobuf serialization fail-closed, spawns `ControlPlaneActor` with private `signer` isolated in memory,
    * and starts the isolated `/control` HTTP server. Exposes ONLY `publicKeyVerifier` (REQ-5.1 / REQ-5.3 / P1).
    */
  def start(
      controlPlaneId: String,
      signer: TokenProofSigner,
      publicKeyVerifier: TokenProofVerifier,
      settings: ControlPlaneSettings,
      httpConfig: ControlPlaneHttpConfig,
      authenticator: ControlPlaneAuthenticator,
      callbacks: ControlPlaneCallbacks = ControlPlaneCallbacks(),
      lotGateway: LotControlGateway = LotControlGateway.Unavailable,
      equipmentGateway: EquipmentControlGateway = EquipmentControlGateway.Unavailable,
      clock: () => Instant = () => Instant.now()
  )(implicit system: ActorSystem[_]): Either[RejectCode, ControlPlaneStandaloneHandle] =
    ControlPlaneSerialization.validate(system).map { _ =>
      val actor = system.systemActorOf(
        ControlPlaneActor(controlPlaneId, signer, settings, callbacks, clock),
        s"monarch-control-plane-${controlPlaneId.replaceAll("[^a-zA-Z0-9_-]", "-")}"
      )
      val routes = new ControlPlaneHttpRoutes(
        controlPlaneId,
        actor,
        authenticator,
        httpConfig.askTimeout,
        lotGateway,
        equipmentGateway,
        httpConfig.opsTokenTtl,
        clock
      )
      val server = ControlPlaneHttpServer.start(httpConfig, routes)(system.executionContext)
      new ControlPlaneStandaloneHandle(controlPlaneId, actor, publicKeyVerifier, server)
    }
}
