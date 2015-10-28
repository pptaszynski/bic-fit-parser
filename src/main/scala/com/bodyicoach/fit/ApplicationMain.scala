package com.bodyicoach.fit

import java.io.ByteArrayInputStream
import java.text.SimpleDateFormat
import java.util
import java.util.{Calendar, Date, Base64}
import java.util.concurrent.TimeoutException

import akka.actor._
import akka.event.{Logging, LoggingAdapter}
import akka.http.scaladsl.Http
import akka.http.scaladsl.marshallers.sprayjson.SprayJsonSupport
import akka.http.scaladsl.marshalling.ToResponseMarshallable
import akka.http.scaladsl.model.HttpEntity
import akka.http.scaladsl.server.Directives._
import akka.http.scaladsl.unmarshalling.{PredefinedFromEntityUnmarshallers, FromRequestUnmarshaller, Unmarshaller}
import akka.stream.{Outlet, Inlet, FlowShape, ActorMaterializer}
import akka.stream.io.Framing
import akka.stream.scaladsl._
import com.bodyicoach.fit.converters.Protocols
import com.bodyicoach.fit.model.BiCData
import com.bodyicoach.fit.model.BiCData._
import com.bodyicoach.fit.parser.{FitDecoderPublisher, LapAggregateStage, SessionAggregateStage}
import com.garmin.fit._
import com.typesafe.config.{Config, ConfigFactory}
import org.json4s.{DefaultFormats, Formats}
import spray.json._

import scala.concurrent.{ExecutionContextExecutor, Future}
import scala.language.postfixOps

trait Service extends Protocols {
  import akka.http.scaladsl.model.StatusCodes.BadRequest
  import SprayJsonSupport._


  implicit val system: ActorSystem
  implicit def executor: ExecutionContextExecutor
  implicit val materializer: ActorMaterializer

  implicit def json4sFormats: Formats = DefaultFormats

  def config: Config
  val logger: LoggingAdapter
  
  val MaxAllowedSessions = 10

  def lexer(bytes: Array[Byte], trackpoints: Boolean): Source[ActivityElem, ActorRef] =
    Source.actorPublisher[ActivityElem](FitDecoderPublisher.props(new ByteArrayInputStream(bytes), trackpoints))

  def lapParser(lexer: Source[ActivityElem, _]): Source[ActivityElem, Any] =
    lexer.transform(() => new LapAggregateStage(100000))

  def sessionParser(parser: Source[ActivityElem, _]): Source[Session, Any] =
    parser.transform(() => new SessionAggregateStage(10000))

  def resultSink(source: Source[Session, _]): Future[Seq[Session]] = source.grouped(MaxAllowedSessions).runWith(Sink.head)

  /*def convertUnits(elem: ActivityElem): ActivityElem = ???

  def mergeParams: (Set[BiCData.Param], Set[BiCData.Param]) => Set[BiCData.Param] = ???

  def graph(bytes: Array[Byte]) = Flow[ActivityElem, Session]() { implicit builder =>
    import FlowGraph.Implicits._

    val elemsIn = new Inlet[ActivityElem]("FitInStream")
    val sessionsOut = new Outlet[Session]("OutStream")

    val unitConverter = builder.add(Flow[ActivityElem].map(convertUnits))
    val fieldsNormalizer = builder.add(Flow[Set[Param]].scan(Set[Param]())(mergeParams))
    val bcast = builder.add(Broadcast[ActivityElem](2))
    val zip = builder.add(Zip[ActivityElem, Set[Param]]())

    val aggregateLaps = new LapAggregateStage(100000)
    val aggregateSession = new SessionAggregateStage(10000)

    elemsIn ~> unitConverter ~> bcast ~> aggregateLaps ~> zip.in0
                                bcast ~> fieldsNormalizer ~> zip.in1
                                                             zip ~> aggregateSession ~> sessionsOut

    (elemsIn.inlet, sessionsOut.outlet)
  }*/

  def normalizeFields(laps: Seq[Lap], fields: Seq[BiCData.Param]): Seq[Lap] = {
    laps.map(lap => Lap(lap.parameters, lap.trackpoints.map(r => r.extendFields(fields))))
  }

  def normalizeFields(session: Session): Session = session match {
    case Session(parameters, fields, laps) => Session(parameters, fields, normalizeFields(laps, fields))
  }

  def convertUnits(elem: ActivityElem): ActivityElem = {
    def semicirclesToDecimalDegrees(sc: Option[Double]): Option[Double] = sc match {
      case Some(semic) =>
        val ddegrees = semic*(180/Math.pow(2, 31))
        //logger.debug(s"Semicircles: $semic converted to decimal degrees $ddegrees")
        Some(ddegrees)
      case None => None
    }
    def convertSummaryParam(p: ValuedParam): ValuedParam = p.name match {
      case "time-start" =>
        StringParam(p.name, {
          val calendar = Calendar.getInstance(util.TimeZone.getTimeZone("UTC"))
          calendar.setTimeInMillis(p.asInstanceOf[LongParam].value)
          val dateTime: Date = calendar.getTime
          val formater = new SimpleDateFormat("yyyy-MM-dd HH:mm")
          formater.format(dateTime)
        })
      case "time-moving" | "time-total" =>
        StringParam(p.name, {
            p match {
              case FloatParam(name, floatValue) =>
                val value: Int = floatValue.toInt
                f"${(value/3600)%60}%02d:${(value/60)%60}%02d:${value%60}%02d"
              case _ => p.value.toString
            }
        })
      case _ => p
    }
    def convertUnitsRecord(rec: Record): Record =
      Record(
             rec.time,
             semicirclesToDecimalDegrees(rec.latitude),
             semicirclesToDecimalDegrees(rec.longitude),
             rec.distance,
             rec.ext
        )
    def convertUnitsLap(lap: Lap): Lap =
      Lap(
        lap.parameters.map(convertSummaryParam),
        lap.trackpoints
      )
    def convertUnitsSession(s: Session): Session =
      Session(
          s.parameters.map(convertSummaryParam),
          s.fields,
          s.laps
        )
    elem match {
      case r: Record =>
        //logger.debug(s"Converting Record: $r")
        convertUnitsRecord(r)
      case l: Lap =>
        //logger.debug(s"Converting Lap: $l")
        convertUnitsLap(l)
      case s: Session =>
        //logger.debug(s"Converting Session: $s")
        convertUnitsSession(s)
      case _ =>
        elem
    }
  }

  val routes = {
    //logRequestResult("akka-http-microservice") {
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
          pathEnd {
            try {
              complete {
                resultSink(
                  sessionParser(
                    lapParser(
                      lexer(decodedData, true).map(convertUnits)
                    )
                  ).map(normalizeFields)
                ).map[ToResponseMarshallable] {
                  sessions => sessions
                }
              }
            } catch {
              case e: TimeoutException => {
                logger.error(s"Error while processing request:\n ${e.getMessage}")
                complete(BadRequest, s"Request timedout")
              }
            }
          } ~
          path("summary") {
            try {
              complete {
                resultSink(
                      lexer(decodedData, false).filter(_.isInstanceOf[Session]).map(convertUnits).map(_.asInstanceOf[Session])
                ).map[ToResponseMarshallable] {
                  sessions => sessions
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
  //}
}

object ApplicationMain extends App with Service {
  override implicit val system = ActorSystem()
  override implicit val executor = system.dispatcher
  override implicit val materializer = ActorMaterializer()

  override val config = ConfigFactory.load()
  override val logger = Logging(system, getClass)

  Http().bindAndHandle(routes, config.getString("http.interface"), config.getInt("http.port"))
}
