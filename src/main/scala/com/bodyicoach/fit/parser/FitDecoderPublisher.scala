package com.bodyicoach.fit.parser

import java.io.InputStream

import akka.actor.Props
import akka.event.{Logging, LoggingAdapter}
import akka.stream.actor.ActorPublisher
import akka.stream.actor.ActorPublisherMessage.Request
import com.bodyicoach.fit.FitMessage.{FitMessage}

import com.bodyicoach.fit.listeners.FitActivityFileMsgListener
import com.garmin.fit._


import scala.collection.immutable.{HashMap, Queue}

object FitDecoderPublisher {
  def props(inputStream: InputStream) = Props.apply(classOf[FitDecoderPublisher], inputStream)
}

class FitDecoderPublisher(inputStream: InputStream) extends ActorPublisher[FitMessage] with FitActivityFileMsgListener {
  import com.bodyicoach.fit.FitMessage._
  import scala.Numeric.Implicits._
  val logger: LoggingAdapter = Logging(this)

  var activityParameters = HashMap[String, Parameter[_]](
    ("timestamp", Parameter("timestamp", "date_time", 0)),
    ("total_timer_time", Parameter("total_timer_time", "int", 0)),
    ("num_sessions", Parameter("num_sessions", "int", 0)),
    ("type", Parameter("type", "event", 0)),
    ("event", Parameter("event", "event", 0)),
    ("event_type", Parameter("event_type", "event_type", 0)),
    ("local_timestamp", Parameter("local_timpestamp", "date_time", 0))
  )

  var buffer = Queue[FitMessage]()
  val decode = new Decode()
  val mesgBroadcaster = new MesgBroadcaster(decode)

  /* Register as ActivityMesgListener */
  mesgBroadcaster.addListener(this.asInstanceOf[ActivityMesgListener])
  mesgBroadcaster.addListener(this.asInstanceOf[SessionMesgListener])
  mesgBroadcaster.addListener(this.asInstanceOf[LapMesgListener])
  mesgBroadcaster.addListener(this.asInstanceOf[RecordMesgListener])

  /* Start processing of input */
  mesgBroadcaster.run(inputStream)

  def completeAndStopIfLastMessage(m: FitMessage): Unit = if (m.isInstanceOf[Activity]) onCompleteThenStop()

  override def receive: Receive = {
    case m: FitMessage =>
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

  override def onMesg(mesg: Mesg): Unit = ???

  override def onMesg(fileIdMesg: FileIdMesg): Unit = ???

  override def onMesg(activityMesg: ActivityMesg): Unit = {
    //logger.debug("Got ActivityMesg callback")
    var fields = HashMap[String, Number]()
    if (null != activityMesg.getTimestamp) fields += (("timestamp", activityMesg.getTimestamp.getTimestamp))
    if (null != activityMesg.getTotalTimerTime) fields += (("total_timer_time", activityMesg.getTotalTimerTime))
    if (null != activityMesg.getNumSessions) fields += (("num_sessions", activityMesg.getNumSessions))
    if (null != activityMesg.getLocalTimestamp) fields += (("local_timestamp", activityMesg.getLocalTimestamp))

    self ! Activity(activityMesg.getTimestamp.getTimestamp, fields)

  }

  override def onMesg(sessionMesg: SessionMesg): Unit = {
    //logger.debug("Got SessionMesg callback")
    var fields = HashMap[String, Number]()
    if (null != sessionMesg.getAvgCadence) fields += (("cadence-avg", sessionMesg.getAvgCadence))
    if (null != sessionMesg.getMaxCadence) fields += (("cadence-max", sessionMesg.getMaxCadence))
    fields += (("cadence-min", 0))
    if (null != sessionMesg.getTotalDistance) fields += (("distance", sessionMesg.getTotalDistance))
    if (null != sessionMesg.getTotalAscent) fields += (("elevation-gain", sessionMesg.getTotalAscent))
    if (null != sessionMesg.getTotalDescent) fields += (("elevation-loss", sessionMesg.getTotalDescent))
    if (null != sessionMesg.getMaxAltitude) fields += (("elevation-max", sessionMesg.getMaxAltitude))
    if (null != sessionMesg.getMinAltitude) fields += (("elevation-min", sessionMesg.getMinAltitude))
    if (null != sessionMesg.getAvgHeartRate) fields += (("hr-avg", sessionMesg.getAvgHeartRate))
    if (null != sessionMesg.getMaxHeartRate) fields += (("hr-max", sessionMesg.getMaxHeartRate))
    if (null != sessionMesg.getMinHeartRate) fields += (("hr-min", sessionMesg.getMinHeartRate))
    if (null != sessionMesg.getAvgPower) fields += (("power-avg", sessionMesg.getAvgPower))
    if (null != sessionMesg.getMaxPower) fields += (("power-max", sessionMesg.getMaxPower))
    if (null != sessionMesg.getAvgSpeed) fields += (("speed-avg", sessionMesg.getAvgSpeed))
    if (null != sessionMesg.getTotalDistance
      && null != sessionMesg.getTotalMovingTime)
      fields += (("speed-moving-avg", sessionMesg.getTotalDistance/sessionMesg.getTotalMovingTime))
    if (null != sessionMesg.getMaxSpeed) fields += (("speed-max", sessionMesg.getMaxSpeed))
    if (null != sessionMesg.getAvgTemperature) fields += (("temperature-avg", sessionMesg.getAvgTemperature))
    if (null != sessionMesg.getMaxTemperature) fields += (("temperature-max", sessionMesg.getMaxTemperature))
    /** TODO: Give information the temperature is not set */
    if (null != sessionMesg.getAvgTemperature) fields += (("temperature-min", sessionMesg.getAvgTemperature))
    if (null != sessionMesg.getTotalMovingTime) fields += (("time-moving", sessionMesg.getTotalMovingTime))
    if (null != sessionMesg.getStartTime) fields += (("time-start", sessionMesg.getStartTime.getTimestamp))
    if (null != sessionMesg.getTotalTimerTime) fields += (("time-total", sessionMesg.getTotalTimerTime))
    /** Ship NP for TSS calculation */
    if (null != sessionMesg.getNormalizedPower) fields += (("power-normalized", sessionMesg.getNormalizedPower))

    self ! Session(timestamp = sessionMesg.getTimestamp.getTimestamp, fields)
  }

  override def onMesg(lapMesg: LapMesg): Unit = {
    //logger.debug("Got LapMesg callback")
    var fields = HashMap[String, Number]()
    if (null != lapMesg.getAvgCadence) fields += (("cadence-avg", lapMesg.getAvgCadence))
    if (null != lapMesg.getMaxCadence) fields += (("cadence-max", lapMesg.getMaxCadence))
    fields += (("cadence-min", 0))
    if (null != lapMesg.getTotalDistance) fields += (("distance", lapMesg.getTotalDistance))
    if (null != lapMesg.getTotalAscent) fields += (("elevation-gain", lapMesg.getTotalAscent))
    if (null != lapMesg.getTotalDescent) fields += (("elevation-loss", lapMesg.getTotalDescent))
    if (null != lapMesg.getMaxAltitude) fields += (("elevation-max", lapMesg.getMaxAltitude))
    if (null != lapMesg.getMinAltitude) fields += (("elevation-min", lapMesg.getMinAltitude))
    if (null != lapMesg.getAvgHeartRate) fields += (("hr-avg", lapMesg.getAvgHeartRate))
    if (null != lapMesg.getMaxHeartRate) fields += (("hr-max", lapMesg.getMaxHeartRate))
    if (null != lapMesg.getMinHeartRate) fields += (("hr-min", lapMesg.getMinHeartRate))
    if (null != lapMesg.getAvgPower) fields += (("power-avg", lapMesg.getAvgPower))
    if (null != lapMesg.getMaxPower) fields += (("power-max", lapMesg.getMaxPower))
    if (null != lapMesg.getAvgSpeed) fields += (("speed-avg", lapMesg.getAvgSpeed))
    if (null != lapMesg.getTotalDistance
      && null != lapMesg.getTotalMovingTime)
      fields += (("speed-moving-avg", lapMesg.getTotalDistance/lapMesg.getTotalMovingTime))
    if (null != lapMesg.getMaxSpeed) fields += (("speed-max", lapMesg.getMaxSpeed))
    if (null != lapMesg.getAvgTemperature) fields += (("temperature-avg", lapMesg.getAvgTemperature))
    if (null != lapMesg.getMaxTemperature) fields += (("temperature-max", lapMesg.getMaxTemperature))
    /** TODO: Give information the temperature is not set */
    if (null != lapMesg.getAvgTemperature) fields += (("temperature-min", lapMesg.getAvgTemperature))
    if (null != lapMesg.getTotalMovingTime) fields += (("time-moving", lapMesg.getTotalMovingTime))
    if (null != lapMesg.getStartTime) fields += (("time-start", lapMesg.getStartTime.getTimestamp))
    if (null != lapMesg.getTotalTimerTime) fields += (("time-total", lapMesg.getTotalTimerTime))
    /** Ship NP for TSS calculation */
    if (null != lapMesg.getNormalizedPower) fields += (("power-normalized", lapMesg.getNormalizedPower))

    self ! Lap(timestamp = lapMesg.getTimestamp.getTimestamp, fields)
  }

  override def onMesg(recordMesg: RecordMesg): Unit = {
    //logger.debug("Got RecordMesg callback")
    var fields = HashMap[String, Number]()
    if (null != recordMesg.getTimestamp) fields += (("timestamp", recordMesg.getTimestamp.getTimestamp))
    if (null != recordMesg.getPositionLat) fields += (("latitude", recordMesg.getPositionLat))
    if (null != recordMesg.getPositionLong) fields += (("longitude", recordMesg.getPositionLong))
    if (null != recordMesg.getDistance) fields += (("distance", recordMesg.getDistance))
    if (null != recordMesg.getSpeed) fields += (("speed", recordMesg.getSpeed))
    if (null != recordMesg.getAltitude) fields += (("elevation", recordMesg.getAltitude))
    if (null != recordMesg.getHeartRate) fields += (("hr", recordMesg.getHeartRate))
    if (null != recordMesg.getTemperature) fields += (("temperature", recordMesg.getTemperature))
    if (null != recordMesg.getCadence) fields += (("cadence", recordMesg.getCadence))
    if (null != recordMesg.getPower) fields += (("power", recordMesg.getPower))

    self ! Record(timestamp = recordMesg.getTimestamp.getTimestamp, fields)
  }

  override def onMesg(eventMesg: EventMesg): Unit = ???

  override def onMesgDefinition(mesgDefinition: MesgDefinition): Unit = ???

}
