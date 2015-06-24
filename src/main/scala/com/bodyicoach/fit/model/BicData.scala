package com.bodyicoach.fit.model

/**
 * Created by ptaku on 6/24/15.
 */
object BicData {

  sealed trait ActivityStruct

  case class Record(time: Long, latitude: Double, longitude: Double, distance: Long, ext: List[Param])
  case class Lap(parameters: List[Param], trackpoints: List[List[Number]]) extends ActivityStruct
  case class Session(parameters: List[Param], laps: List[Lap]) extends ActivityStruct
  case class Workout(sessions: List[Session]) extends ActivityStruct

  sealed class Param(name: String, value: Any)


}
