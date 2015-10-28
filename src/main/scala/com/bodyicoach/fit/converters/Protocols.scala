package com.bodyicoach.fit.converters

import com.bodyicoach.fit.model.BiCData._
import spray.json._

/**
 * Created by ptaku on 10/28/15.
 */
trait Protocols extends DefaultJsonProtocol {


  sealed trait FitFileRequest
  case class FitData(data: String) extends FitFileRequest

  implicit val fitDataFormat: RootJsonFormat[FitData] = jsonFormat1(FitData.apply)

  //implicit val lapStructDataFormat = jsonFormat3(LapStruct.apply)
  implicit val lapStructDataFormat = new RootJsonFormat[Lap] {

    override def read(json: JsValue): Lap = ???

    override def write(obj: Lap): JsValue = {
      //val definitionJsonArray = JsArray(obj.parameters.map(p => JsString(p.name)).toVector)
      val valuesJsonArray = JsArray(obj.trackpoints.map { tp =>
        var vector: Vector[JsValue] = Vector()
        vector :+= JsNumber(tp.time)
        tp.latitude match {
          case Some(value) => vector :+= JsNumber(value)
          case None => vector :+= JsNumber(0)
        }
        tp.longitude match {
          case Some(value) => vector :+= JsNumber(value)
          case None => vector :+= JsNumber(0)
        }
        tp.distance match {
          case Some(value) => vector :+= JsNumber(value)
          case None => vector :+= JsNumber(0)
        }
        tp.ext.foreach(vector :+= param2JsonValue(_))
        JsArray(vector)
      }.toVector)
      JsObject(
        "parameters" -> JsObject(obj.parameters.map(param2KeyValue(_)).toMap[String, JsValue]),
        "trackpoints" -> valuesJsonArray
      )
    }
  }

  implicit val sessionDataFormat = new RootJsonFormat[Session] {
    override def write(obj: Session): JsValue = {
      var map = Map[String, JsValue](
          "parameters" -> JsObject(obj.parameters.map(param2KeyValue(_)).toMap[String, JsValue])
        )
      if (!obj.fields.isEmpty) map += ("fields" -> JsArray(obj.fields.map(f => JsString(f.name)).toVector))
      if (!obj.laps.isEmpty) map += ("laps" -> JsArray(obj.laps.map(l => lapStructDataFormat.write(l)).toVector))
      JsObject(map)
    }
    override def read(json: JsValue): Session = ???
  }

  implicit val sessionsSeqDataFormat = new RootJsonFormat[Seq[Session]] {
    override def write(obj: Seq[Session]): JsValue = JsArray(obj.map(s => sessionDataFormat.write(s)).toVector)

    override def read(json: JsValue): Seq[Session] = ???
  }

  implicit def param2JsonValue(valuedParam: ValuedParam): JsValue = valuedParam match {
    case StringParam(_, value) => JsString(value)
    case IntParam(_, value) => JsNumber(value)
    case ShortParam(_, value) => JsNumber(value)
    case LongParam(_, value) => JsNumber(value)
    case FloatParam(_, value) => JsNumber(value)
    case DoubleParam(_, value) => JsNumber(value)
  }

  implicit def param2KeyValue(valuedParam: ValuedParam): Tuple2[String, JsValue] = (valuedParam.name -> valuedParam)

  implicit val numberFormat = new RootJsonFormat[Number] {
    override def read(json: JsValue): Number = json.convertTo[Double]

    override def write(obj: Number): JsValue = JsNumber(obj.doubleValue())
  }
}
