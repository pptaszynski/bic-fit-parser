package com.bodyicoach.fit

import java.io.{ByteArrayInputStream, InputStream}
import java.util.Base64
import java.util.concurrent.TimeoutException

import akka.actor._
import akka.event.{Logging, LoggingAdapter}
import akka.http.scaladsl.Http
import akka.http.scaladsl.model.{HttpResponse,ResponseEntity}
import akka.stream.actor.ActorPublisher
import akka.stream.{ActorFlowMaterializer, FlowMaterializer}
import akka.stream.FlowMaterializer
import akka.event.Logging
import akka.http.scaladsl.Http
import akka.http.scaladsl.server.Directives._
import akka.stream.scaladsl.{Sink, Flow, Source}
import akka.stream.stage.StatefulStage
import akka.stream.FlowMaterializer
import akka.util.ByteString
import com.bodyicoach.fit.FitMessage.{FitMessage}
import com.bodyicoach.fit.parser.{LapStruct, ActivityStruct, LapAggregatorStage, FitDecoderPublisher}
import com.typesafe.config.{Config, ConfigFactory}
import org.json4s.{DefaultFormats, Formats}
import spray.json._
import akka.http.scaladsl.marshallers.sprayjson.SprayJsonSupport._

import akka.http.scaladsl.marshalling.ToResponseMarshallable


import scala.collection.immutable.HashMap
import scala.concurrent.{Future, Await, ExecutionContextExecutor}
import scala.concurrent.duration._
import scala.language.postfixOps

import com.garmin.fit._

import scala.util.parsing.json.JSONArray
import scala.util.{Failure, Success}

sealed trait FitFileRequest
case class FitData(data: String)

trait Protocols extends DefaultJsonProtocol {
  implicit val fitDataFormat = jsonFormat1(FitData.apply)
  //implicit val lapStructDataFormat = jsonFormat3(LapStruct.apply)
  implicit val lapStructDataFormat = new RootJsonFormat[LapStruct] {
    override def read(json: JsValue): LapStruct = ???
    /*json match {
      case JsObject(fields) =>
        if (fields.isDefinedAt("parameters") && fields.isDefinedAt("trackpoints")) {
          val summary = fields("parameters")
          val trackpoints = fields("trackpoints")
          LapStruct(summary.convertTo[HashMap[String, Number]], fields("trackPointsDef").convertTo[List[String]],
            fields("trackPoints").convertTo[List[List[Any]]])
        }
    }*/

    override def write(obj: LapStruct): JsValue = {
      val definitionJsonArray = JsArray(obj.trackPointsDef.map(name => JsString(name)).toVector)
      val valuesJsonArray = obj.trackPoints.map(tp => JsArray(tp.map(tpv => JsNumber(tpv.doubleValue())).toVector)).toVector
      val fullTrackpoints = JsArray(definitionJsonArray +: valuesJsonArray)
      JsObject(
        "parameters" -> JsObject(obj.summary.map { pair =>
          (pair._1 -> JsNumber(pair._2.doubleValue))
        }),
        "trackpoints" -> fullTrackpoints
      )
    }
  }
  implicit val numberFormat = new RootJsonFormat[Number] {
    override def read(json: JsValue): Number = json.convertTo[Double]

    override def write(obj: Number): JsValue = JsNumber(obj.doubleValue())
  }
}


trait Service extends Protocols {
  import akka.http.scaladsl.model.StatusCodes.{BadRequest, InternalServerError}

  implicit val system: ActorSystem
  implicit def executor: ExecutionContextExecutor
  implicit val materializer: FlowMaterializer

  implicit def json4sFormats: Formats = DefaultFormats

  def config: Config
  val logger: LoggingAdapter

  def lexer(bytes: Array[Byte]): Source[FitMessage.FitMessage, ActorRef] =
    Source.actorPublisher[FitMessage](FitDecoderPublisher.props(new ByteArrayInputStream(bytes)))

  def parser(lexer: Source[FitMessage.FitMessage, _]): Source[LapStruct, Any] =
    lexer.transform(() => new LapAggregatorStage(100000)).map {
        lap => logger.debug(lap.toString); lap
      }

  def resultSink(source: Source[LapStruct, _]): Future[LapStruct] = source.runWith(Sink.head)



  val routes = {
    logRequestResult("akka-http-microservice") {
      (pathPrefix("fit") & post & decodeRequest) {
        /**
         * Do the processing of file, etc.
         */
        entity(as[FitData]) { fitData: FitData =>
          val decodedData = Base64.getDecoder.decode(fitData.data)
          val fileIntegrity = Decode.checkIntegrity(new ByteArrayInputStream(decodedData))

          if (!fileIntegrity) {
            logger.error(s"File Integrity check failed")
            complete(BadRequest, s"File integrity check failed")
          }
          else {

            try {
              complete {
                resultSink(parser(lexer(decodedData))).map[ToResponseMarshallable] {
                  ls => ls
                }
              }
            } catch {
              case e: TimeoutException => {
                logger.error(s"Error while processing request:\n ${e.getMessage}")
                complete(BadRequest, s"Request timedout")
              }
            }
          }
        }
          /** Adjust response for summary */
      }
    }
  }
}

object ApplicationMain extends App with Service {
  override implicit val system = ActorSystem()
  override implicit val executor = system.dispatcher
  override implicit val materializer = ActorFlowMaterializer()

  override val config = ConfigFactory.load()
  override val logger = Logging(system, getClass)

  Http().bindAndHandle(routes, config.getString("http.interface"), config.getInt("http.port"))
}