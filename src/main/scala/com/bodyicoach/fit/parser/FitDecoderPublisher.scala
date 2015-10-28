package com.bodyicoach.fit.parser

import java.io.InputStream
import java.time.ZoneId
import java.util
import java.util.{Calendar, ArrayList}

import akka.actor.Props
import akka.event.{Logging, LoggingAdapter}
import akka.stream.actor.ActorPublisher
import akka.stream.actor.ActorPublisherMessage.Request
import com.bodyicoach.fit.listeners.FitActivityFileMsgListener
import com.bodyicoach.fit.model.BiCData.ActivityElem
import com.garmin.fit._

import scala.collection.immutable.Queue

object FitDecoderPublisher {
  def props(inputStream: InputStream, full: Boolean) = Props.apply(classOf[FitDecoderPublisher], inputStream, full)
}

class FitDecoderPublisher(inputStream: InputStream, full: Boolean) extends ActorPublisher[ActivityElem]
  with FitActivityFileMsgListener {
  import com.bodyicoach.fit.model.BiCData._
  val logger: LoggingAdapter = Logging(this)

  val cal: Calendar = Calendar.getInstance(util.TimeZone.getTimeZone("UTC"))
  cal.set(1989, Calendar.DECEMBER, 31, 0, 0, 0)
  val timeStart = cal.getTime
  var buffer = Queue[ActivityElem]()
  var firstTimeStamp = 0L
  val decode = new Decode()
  val mesgBroadcaster = new MesgBroadcaster(decode)

  /* Register as ActivityMesgListener */
  mesgBroadcaster.addListener(this.asInstanceOf[SessionMesgListener])
  mesgBroadcaster.addListener(this.asInstanceOf[ActivityMesgListener])
  if (full) {
    mesgBroadcaster.addListener(this.asInstanceOf[LapMesgListener])
    mesgBroadcaster.addListener(this.asInstanceOf[RecordMesgListener])
  }
  /* Start processing of input */
  mesgBroadcaster.run(inputStream)

  def completeAndStopIfLastMessage(m: ActivityElem): Unit = if (m.isInstanceOf[Activity]) onCompleteThenStop()

  override def receive: Receive = {
    case m: ActivityElem =>
      //logger.debug(s"Received message: ${m.toString}.")
      if (totalDemand > 0) {
        onNext(m)
        completeAndStopIfLastMessage(m)
      }
      else {
        buffer = buffer.enqueue(m)
      }
    case Request(number) =>
      //logger.debug(s"Received request for ${number} messages.")
      drainBuffer()
  }

  def drainBuffer(): Unit = {
    //logger.debug(s"Draining buffer of size ${buffer.size} when demand $totalDemand")
    while (totalDemand > 0 && buffer.nonEmpty) {
      buffer.dequeueOption match {
        case Some((elem, newBuffer)) => {
          buffer = newBuffer
          onNext(elem)
          completeAndStopIfLastMessage(elem)
        }
        case None => return
      }
    }
    //logger.debug("Completed draining buffer")
  }

  var lapMinCadence: Short = Short.MaxValue
  var sessionMinCadence: Short = Short.MaxValue
  
  private def setLapMinCadence(that: Short) = lapMinCadence = lapMinCadence.min(that);
  private def setSesssionMinCadence(that: Short) = sessionMinCadence = sessionMinCadence.min(that);

  override def onMesg(mesg: Mesg): Unit = ???

  override def onMesg(fileIdMesg: FileIdMesg): Unit = ???

  override def onMesg(activityMesg: ActivityMesg): Unit = {
    logger.debug("Got ActivityMesg callback")

    var fields = List[ValuedParam]()
    if (null != activityMesg.getTimestamp) fields :+= LongParam("timestamp", activityMesg.getTimestamp.getTimestamp)
    if (null != activityMesg.getTotalTimerTime) fields :+= FloatParam("total_timer_time", activityMesg.getTotalTimerTime)
    if (null != activityMesg.getNumSessions) fields :+= IntParam("num_sessions", activityMesg.getNumSessions)
    if (null != activityMesg.getLocalTimestamp) fields :+= LongParam("local_timestamp", activityMesg.getLocalTimestamp)


    self ! Activity(fields, List())

  }

  override def onMesg(sessionMesg: SessionMesg): Unit = {
    //logger.debug("Got SessionMesg callback")
    var params = List[ValuedParam]()
    if (null != sessionMesg.getAvgCadence) params :+= ShortParam("cadence-avg", sessionMesg.getAvgCadence)
    if (null != sessionMesg.getMaxCadence) params :+= ShortParam("cadence-max", sessionMesg.getMaxCadence)
    if (sessionMinCadence != Short.MaxValue) params :+= ShortParam("cadence-min", sessionMinCadence)
    if (null != sessionMesg.getTotalDistance) params :+= FloatParam("distance", sessionMesg.getTotalDistance)
    if (null != sessionMesg.getTotalAscent) params :+= IntParam("elevation-gain", sessionMesg.getTotalAscent)
    if (null != sessionMesg.getTotalDescent) params :+= IntParam("elevation-loss", sessionMesg.getTotalDescent)
    if (null != sessionMesg.getMaxAltitude) params :+= FloatParam("elevation-max", sessionMesg.getMaxAltitude)
    if (null != sessionMesg.getMinAltitude) params :+= FloatParam("elevation-min", sessionMesg.getMinAltitude)
    if (null != sessionMesg.getAvgHeartRate) params :+= ShortParam("hr-avg", sessionMesg.getAvgHeartRate)
    if (null != sessionMesg.getMaxHeartRate) params :+= ShortParam("hr-max", sessionMesg.getMaxHeartRate)
    if (null != sessionMesg.getMinHeartRate) params :+= ShortParam("hr-min", sessionMesg.getMinHeartRate)
    if (null != sessionMesg.getAvgPower) params :+= IntParam("power-avg", sessionMesg.getAvgPower)
    if (null != sessionMesg.getMaxPower) params :+= IntParam("power-max", sessionMesg.getMaxPower)
    if (null != sessionMesg.getAvgSpeed) params :+= FloatParam("speed-avg", sessionMesg.getAvgSpeed)
    if (null != sessionMesg.getTotalDistance
      && null != sessionMesg.getTotalMovingTime)
      params :+= FloatParam("speed-moving-avg", sessionMesg.getTotalDistance/sessionMesg.getTotalMovingTime)
    if (null != sessionMesg.getMaxSpeed) params :+= FloatParam("speed-max", sessionMesg.getMaxSpeed)
    if (null != sessionMesg.getAvgTemperature) params :+= ShortParam("temperature-avg", sessionMesg.getAvgTemperature.toShort)
    if (null != sessionMesg.getMaxTemperature) params :+= ShortParam("temperature-max", sessionMesg.getMaxTemperature.toShort)
    /** TODO: Give information the temperature is not set */
    if (null != sessionMesg.getAvgTemperature) params :+= ShortParam("temperature-min", sessionMesg.getAvgTemperature.toShort)
    if (null != sessionMesg.getTotalMovingTime) params :+= FloatParam("time-moving", sessionMesg.getTotalMovingTime)
    if (null != sessionMesg.getStartTime) params :+= LongParam("time-start", convertGarminDateTimeToMillis(sessionMesg.getStartTime))
    if (null != sessionMesg.getTotalTimerTime) params :+= FloatParam("time-total", sessionMesg.getTotalTimerTime)
    /** Ship NP for TSS calculation */
    if (null != sessionMesg.getNormalizedPower) params :+= IntParam("power-normalized", sessionMesg.getNormalizedPower)
    if (null != sessionMesg.getTrainingStressScore) params :+= FloatParam("tss", sessionMesg.getTrainingStressScore)
    sessionMinCadence = Short.MaxValue
    self ! Session(parameters = params, fields = List(), laps = List())
  }

  override def onMesg(lapMesg: LapMesg): Unit = {
    //logger.debug("Got LapMesg callback")
    var fields = List[ValuedParam]()
    if (null != lapMesg.getAvgCadence) fields :+= ShortParam("cadence-avg", lapMesg.getAvgCadence)
    if (null != lapMesg.getMaxCadence) fields :+= ShortParam("cadence-max", lapMesg.getMaxCadence)
    if (lapMinCadence != Short.MaxValue) fields :+= ShortParam("cadence-min", lapMinCadence)
    if (null != lapMesg.getTotalDistance) fields :+= FloatParam("distance", lapMesg.getTotalDistance)
    if (null != lapMesg.getTotalAscent) fields :+= IntParam("elevation-gain", lapMesg.getTotalAscent)
    if (null != lapMesg.getTotalDescent) fields :+= IntParam("elevation-loss", lapMesg.getTotalDescent)
    if (null != lapMesg.getMaxAltitude) fields :+= FloatParam("elevation-max", lapMesg.getMaxAltitude)
    if (null != lapMesg.getMinAltitude) fields :+= FloatParam("elevation-min", lapMesg.getMinAltitude)
    if (null != lapMesg.getAvgHeartRate) fields :+= ShortParam("hr-avg", lapMesg.getAvgHeartRate)
    if (null != lapMesg.getMaxHeartRate) fields :+= ShortParam("hr-max", lapMesg.getMaxHeartRate)
    if (null != lapMesg.getMinHeartRate) fields :+= ShortParam("hr-min", lapMesg.getMinHeartRate)
    if (null != lapMesg.getAvgPower) fields :+= IntParam("power-avg", lapMesg.getAvgPower)
    if (null != lapMesg.getMaxPower) fields :+= IntParam("power-max", lapMesg.getMaxPower)
    if (null != lapMesg.getAvgSpeed) fields :+= FloatParam("speed-avg", lapMesg.getAvgSpeed)
    if (null != lapMesg.getTotalDistance
      && null != lapMesg.getTotalMovingTime)
      fields :+= FloatParam("speed-moving-avg", lapMesg.getTotalDistance/lapMesg.getTotalMovingTime)
    if (null != lapMesg.getMaxSpeed) fields :+= FloatParam("speed-max", lapMesg.getMaxSpeed)
    if (null != lapMesg.getAvgTemperature) fields :+= ShortParam("temperature-avg", lapMesg.getAvgTemperature.toShort)
    if (null != lapMesg.getMaxTemperature) fields :+= ShortParam("temperature-max", lapMesg.getMaxTemperature.toShort)
    /** TODO: Give information the temperature is not set */
    if (null != lapMesg.getAvgTemperature) fields :+= ShortParam("temperature-min", lapMesg.getAvgTemperature.toShort)
    if (null != lapMesg.getTotalMovingTime) fields :+= FloatParam("time-moving", lapMesg.getTotalMovingTime)
    if (null != lapMesg.getStartTime) fields :+= LongParam("time-start", convertGarminDateTimeToMillis(lapMesg.getStartTime))
    if (null != lapMesg.getTotalTimerTime) fields :+= FloatParam("time-total", lapMesg.getTotalTimerTime)
    /** Ship NP for TSS calculation */
    if (null != lapMesg.getNormalizedPower) fields :+= IntParam("power-normalized", lapMesg.getNormalizedPower)
    setSesssionMinCadence(lapMinCadence)
    lapMinCadence = Short.MaxValue
    self ! Lap(parameters = fields, trackpoints = List())
  }

  override def onMesg(recordMesg: RecordMesg): Unit = {
    //logger.debug("Got RecordMesg callback")
    var fields = Set[ValuedParam]()
    var time = 0L;
    var lat: Option[Double] = None
    var long: Option[Double] = None
    var dist: Option[Float] = None
    if (firstTimeStamp == 0) firstTimeStamp = recordMesg.getTimestamp.getTimestamp
    if (null != recordMesg.getTimestamp) time = recordMesg.getTimestamp.getTimestamp - firstTimeStamp
    if (null != recordMesg.getPositionLat) lat = Some(recordMesg.getPositionLat.toDouble)
    if (null != recordMesg.getPositionLong) long = Some(recordMesg.getPositionLong.toDouble)
    if (null != recordMesg.getDistance) dist = Some(recordMesg.getDistance)
    if (null != recordMesg.getSpeed) fields = fields + FloatParam("speed", recordMesg.getSpeed)
    if (null != recordMesg.getAltitude) fields = fields + FloatParam("elevation", recordMesg.getAltitude)
    if (null != recordMesg.getHeartRate) fields = fields + ShortParam("hr", recordMesg.getHeartRate)
    if (null != recordMesg.getTemperature) fields = fields + ShortParam("temperature", recordMesg.getTemperature.toShort)
    if (null != recordMesg.getCadence) {
      fields = fields + ShortParam("cadence", recordMesg.getCadence)
      setLapMinCadence(recordMesg.getCadence)
    }
    if (null != recordMesg.getPower) fields = fields + IntParam("power", recordMesg.getPower)

    self ! Record(time = time, latitude = lat, longitude = long, distance = dist, ext = fields)
  }

  override def onMesg(eventMesg: EventMesg): Unit = ???

  override def onMesgDefinition(mesgDefinition: MesgDefinition): Unit = {
    if (mesgDefinition.getNum == 20) {
      val fieldsDefs: Array[FieldDefinition] = mesgDefinition.getFields.toArray.asInstanceOf[Array[FieldDefinition]]
        //.asInstanceOf[Array[FieldDefinition]]
      val fields = fieldsDefs.map(fd => fd.getType)
    }
  }


  def convertGarminDateTimeToMillis(dateTime: DateTime): Long = dateTime.getTimestamp*1000 + cal.getTimeInMillis

}
