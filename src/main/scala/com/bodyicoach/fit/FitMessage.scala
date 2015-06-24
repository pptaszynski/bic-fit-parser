package com.bodyicoach.fit

import akka.http.scaladsl.model.DateTime

import scala.collection.immutable.HashMap

/**
 * Created by ptaku on 6/16/15.
 */
package object FitMessage {

  sealed abstract class FitMessage(val timestamp: Long) {
  }

  case class Record(override val timestamp: Long, data: HashMap[String, Number]) extends FitMessage(timestamp)

  case class Lap(override val timestamp: Long, data: HashMap[String, Number]) extends FitMessage(timestamp)

  case class Session(override val timestamp: Long, data: HashMap[String, Number]) extends FitMessage(timestamp)

  case class Activity(override val timestamp: Long, data: HashMap[String, Number]) extends FitMessage(timestamp)

  case class Parameter[T](name: String, unit: String, zero: T)

  //case class Definition() extends FitMessage

}

